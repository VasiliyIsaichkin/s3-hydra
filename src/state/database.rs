pub use super::projection_pool::{Client, Pool};
use super::{Result, StateError};
use crate::runtime::config::Database;
use deadpool_postgres::{Manager, ManagerConfig, RecyclingMethod, Runtime};
use rustls::{
	ClientConfig, RootCertStore,
	pki_types::{CertificateDer, pem::PemObject},
};
use secrecy::{ExposeSecret, SecretString};
use std::{sync::Arc, time::Duration};
use tokio_postgres_rustls::MakeRustlsConnect;

// Intentionally no Debug: pool manager contains the parsed password-bearing DSN.
#[derive(Clone)]
pub struct Pools {
	pub foreground: Pool,
	pub background: Pool,
	pub management: Pool,
}

pub fn pool(database: &Database, dsn: &SecretString, size: usize) -> Result<Pool> {
	let (config, tls) = connection_settings(database, dsn)?;
	if size == 0 {
		return Err(StateError::Configuration);
	}
	let manager = Manager::from_config(
		config,
		MakeRustlsConnect::new(tls),
		ManagerConfig {
			recycling_method: RecyclingMethod::Fast,
		},
	);
	deadpool_postgres::Pool::builder(manager)
		.max_size(size)
		.runtime(Runtime::Tokio1)
		.wait_timeout(Some(Duration::from_secs(5)))
		.build()
		.map(Pool::new)
		.map_err(|_| StateError::Configuration)
}

fn connection_settings(database: &Database, dsn: &SecretString) -> Result<(tokio_postgres::Config, ClientConfig)> {
	if !database.tls_required {
		return Err(StateError::Configuration);
	}
	let path = database.ca_cert_path.as_ref().ok_or(StateError::Configuration)?;
	let pem = std::fs::read(path).map_err(|_| StateError::Configuration)?;
	let mut roots = RootCertStore::empty();
	for cert in CertificateDer::pem_slice_iter(&pem) {
		roots.add(cert.map_err(|_| StateError::Configuration)?).map_err(|_| StateError::Configuration)?;
	}
	if roots.is_empty() {
		return Err(StateError::Configuration);
	}
	let tls = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
		.with_safe_default_protocol_versions()
		.map_err(|_| StateError::Configuration)?
		.with_root_certificates(roots)
		.with_no_client_auth();
	let mut config: tokio_postgres::Config = dsn.expose_secret().parse().map_err(|_| StateError::Configuration)?;
	// rustls always verifies CA and hostname. Never accept DSN opt-out or Unix sockets.
	if config.get_hosts().is_empty() || config.get_hosts().iter().any(|host| !matches!(host, tokio_postgres::config::Host::Tcp(_))) {
		return Err(StateError::Configuration);
	}
	config.ssl_mode(tokio_postgres::config::SslMode::Require);
	config.connect_timeout(Duration::from_secs(5));
	config.options(
		"-c search_path=hydra,pg_catalog -c synchronous_commit=on -c statement_timeout=10000 -c lock_timeout=5000 -c idle_in_transaction_session_timeout=10000",
	);
	Ok((config, tls))
}

/// One dedicated LISTEN connection, verified with the same CA/name policy as pools.
/// Notifications are hints; a 30s fallback independently recovers lost hints.
pub struct Signals {
	pub recovery: Arc<tokio::sync::Notify>,
	pub peer: Arc<tokio::sync::Notify>,
	pub observation: Arc<tokio::sync::Notify>,
	pub native_policy: Arc<tokio::sync::Notify>,
	pub backpressure: Arc<tokio::sync::Notify>,
	pub foreground_pressure: Arc<tokio::sync::Notify>,
}

pub fn notifications(
	database: &Database,
	dsn: &SecretString,
	mut shutdown: tokio::sync::watch::Receiver<bool>,
	ui_dirty: Arc<tokio::sync::Notify>,
	ui_published: Arc<tokio::sync::Notify>,
) -> Result<(Signals, tokio::task::JoinHandle<()>)> {
	let (config, tls) = connection_settings(database, dsn)?;
	let notify = Arc::new(tokio::sync::Notify::new());
	let wake = notify.clone();
	let policy = Arc::new(tokio::sync::Notify::new());
	let policy_wake = policy.clone();
	let backpressure = Arc::new(tokio::sync::Notify::new());
	let backpressure_wake = backpressure.clone();
	let foreground_pressure = Arc::new(tokio::sync::Notify::new());
	let foreground_wake = foreground_pressure.clone();
	let peer = Arc::new(tokio::sync::Notify::new());
	let peer_wake = peer.clone();
	let recovery = Arc::new(tokio::sync::Notify::new());
	let recovery_wake = recovery.clone();
	let task = tokio::spawn(async move {
		loop {
			if *shutdown.borrow() {
				break;
			}
			if let Ok((client, mut connection)) = config.connect(MakeRustlsConnect::new(tls.clone())).await {
				let events = wake.clone();
				let policy_events = policy_wake.clone();
				let backpressure_events = backpressure_wake.clone();
				let foreground_events = foreground_wake.clone();
				let peer_events = peer_wake.clone();
				let recovery_events = recovery_wake.clone();
				let dirty_events = ui_dirty.clone();
				let published_events = ui_published.clone();
				let mut driver = tokio::spawn(async move {
					while let Some(Ok(message)) = futures_util::future::poll_fn(|cx| connection.poll_message(cx)).await {
						if let tokio_postgres::AsyncMessage::Notification(notification) = message {
							if notification.channel() == "hydra_ui_dirty" {
								dirty_events.notify_one();
							} else if notification.channel() == "hydra_ui_published" {
								published_events.notify_waiters();
							} else if notification.channel() == "hydra_recovery" {
								recovery_events.notify_one();
							} else if notification.channel().starts_with("hydra_peer_") {
								peer_events.notify_waiters();
							} else if notification.channel() == "hydra_native_policy" {
								policy_events.notify_one();
							} else if notification.channel() == "hydra_source_backpressure" {
								backpressure_events.notify_one();
							} else if notification.channel() == "hydra_foreground_pressure" {
								foreground_events.notify_one();
							} else {
								events.notify_one();
							}
						}
					}
				});
				if client
					.batch_execute("LISTEN hydra_observer; LISTEN hydra_native_policy; LISTEN hydra_source_backpressure; LISTEN hydra_foreground_pressure; LISTEN hydra_peer_outbox; LISTEN hydra_peer_inbox; LISTEN hydra_recovery; LISTEN hydra_ui_dirty; LISTEN hydra_ui_published")
					.await
					.is_ok()
				{
					wake.notify_one();
					policy_wake.notify_one();
					backpressure_wake.notify_one();
					foreground_wake.notify_one();
					peer_wake.notify_waiters();
					recovery_wake.notify_one();
					tokio::select! { _=shutdown.changed()=>{driver.abort();break;}, _=&mut driver=>{} }
				}
				driver.abort();
			}
			tokio::select! {_=shutdown.changed()=>break,_=tokio::time::sleep(Duration::from_secs(30))=>{}}
		}
	});
	Ok((
		Signals {
			recovery,
			peer,
			observation: notify,
			native_policy: policy,
			backpressure,
			foreground_pressure,
		},
		task,
	))
}

impl Pools {
	pub fn new(database: &Database, dsn: &SecretString) -> Result<Self> {
		Ok(Self {
			foreground: pool(database, dsn, database.pool.foreground)?,
			background: pool(database, dsn, database.pool.background)?,
			management: pool(database, dsn, database.pool.management)?,
		})
	}
	pub async fn check(&self) -> Result<()> {
		let client = self.management.get().await.map_err(|_| StateError::Unavailable)?;
		let role = client
			.query_one(
				"SELECT current_user='hydra_runtime' AND NOT pg_has_role(current_user,'hydra_migration','MEMBER')",
				&[],
			)
			.await?;
		if !role.get::<_, bool>(0) {
			return Err(StateError::Configuration);
		}
		let rows = client.query("SELECT version,digest FROM hydra.schema_migration ORDER BY version", &[]).await?;
		if rows.len() != super::migrations::MIGRATIONS.len() {
			return Err(StateError::Migration);
		}
		use sha2::{Digest, Sha256};
		for (i, row) in rows.iter().enumerate() {
			if row.get::<_, i32>(0) != (i + 1) as i32 || row.get::<_, Vec<u8>>(1) != Sha256::digest(super::migrations::MIGRATIONS[i].as_bytes()).to_vec() {
				return Err(StateError::Migration);
			}
		}
		Ok(())
	}
	pub async fn check_identity(&self, installation: uuid::Uuid, site: uuid::Uuid) -> Result<()> {
		let client = self.management.get().await.map_err(|_| StateError::Unavailable)?;
		let row = client
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM installation WHERE id=$1) AND EXISTS(SELECT 1 FROM site WHERE id=$2 AND NOT deleted)",
				&[&installation, &site],
			)
			.await?;
		if !row.get::<_, bool>(0) {
			return Err(StateError::Conflict);
		}
		Ok(())
	}
}
