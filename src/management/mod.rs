mod admission;
#[cfg(feature = "embedded-ui")]
mod assets;
mod attention;
mod audit;
mod audit_view;
mod auth;
mod bindings;
mod capability_dto;
mod convergence;
mod cursor;
mod diagnostics;
mod error;
pub(crate) mod feed;
mod idempotency;
pub mod keys;
mod mutation;
mod operations;
mod pages;
mod policies;
mod read_model;
pub(crate) mod recovery;
mod replacement;
mod resources;
mod routes;
mod s3_recovery;
mod sites;
mod sources;
mod status;
mod uploads;
mod users;
mod validation;
use crate::{password::Passwords, security::KeyRing};
pub use error::{ApiError, Result};
pub use feed::run as run_events;
use std::sync::Arc;
use uuid::Uuid;
pub struct Management {
	pub pool: crate::state::database::Pool,
	pub keyring: Arc<KeyRing>,
	pub installation: Uuid,
	pub origin: String,
	pub passwords: Passwords,
	pub dummy_hash: secrecy::SecretString,
	pub max_body: usize,
	pub source_trust: Vec<(String, Vec<u8>)>,
	pub observation: crate::runtime::config::Observation,
	pub backpressure: Arc<crate::sources::backpressure::Hub>,
	pub lifecycle: Arc<crate::runtime::lifecycle::Lifecycle>,
	pub recovery: crate::state::recovery::Guard,
	pub peer_context: Option<crate::replication::journal::Context>,
	pub default_partition_background: String,
	pub recovery_pool: crate::state::database::Pool,
	pub recovery_options: crate::runtime::config::Recovery,
	pub rejoin_after: std::time::Duration,
	pub(crate) feed: feed::Feed,
}
impl Management {
	pub async fn new(config: &crate::runtime::config::ValidatedConfig, pool: crate::state::database::Pool) -> Result<Arc<Self>> {
		let recovery = crate::state::recovery::Guard::new(config.config.installation_id, config.config.site_id, config.config.database.recovery_epoch);
		recovery.configure(&pool, config.config.database.history_lost).await?;
		let peer_context = {
			let mut db = pool.get().await.map_err(|_| ApiError::unavailable())?;
			let tx = db.transaction().await?;
			let peer = crate::replication::journal::context(&tx).await?;
			if peer.is_some() != config.config.replication.enabled
				|| peer.is_some_and(|p| p.installation != config.config.installation_id || p.site != config.config.site_id)
			{
				return Err(ApiError::new(503, "PeerConfigurationMismatch"));
			}
			peer
		};
		let keyring = Arc::new(KeyRing::parse(config.master_keyring.as_ref().ok_or(ApiError::unavailable())?)?);
		if let Some(context) = peer_context {
			let mut db = pool.get().await.map_err(|_| ApiError::unavailable())?;
			let tx = db.transaction().await?;
			crate::replication::control::initialize_baseline(&tx, context, &keyring).await?;
			crate::state::commit(tx).await?;
		}
		let passwords = Passwords;
		let dummy_hash = passwords.hash(crate::security::random_token()?).await.map_err(|_| ApiError::unavailable())?;
		Ok(Arc::new(Self {
			feed: feed::Feed::new(config)?,
			recovery_pool: crate::state::database::pool(&config.config.database, config.postgres_dsn.as_ref().ok_or(ApiError::unavailable())?, 2)?,
			recovery_options: config.config.recovery.clone(),
			rejoin_after: config.config.replication.rejoin.manual_review_after,
			default_partition_background: config.config.replication.default_partition_background.clone(),
			peer_context,
			recovery,
			lifecycle: crate::runtime::lifecycle::Lifecycle::ready(),
			backpressure: crate::sources::backpressure::Hub::new(pool.clone(), config.config.limits.max_client_requests),
			pool,
			keyring,
			installation: config.config.installation_id,
			origin: config.config.management.public_origin.clone(),
			passwords,
			dummy_hash,
			max_body: config.config.management.max_request_body_bytes as usize,
			observation: config.config.observation.clone(),
			source_trust: config
				.config
				.sources
				.tls_trust_profiles
				.iter()
				.map(|p| Ok((p.endpoint_origin.clone(), std::fs::read(&p.ca_cert_path).map_err(|_| ApiError::unavailable())?)))
				.collect::<Result<_>>()?,
		}))
	}
	pub fn is_writer(&self) -> bool {
		// Site priority does not grant write admission. Each ready local PG does.
		true
	}
}
pub fn router(state: Arc<Management>) -> axum::Router {
	axum::Router::new().fallback(auth::dispatch).with_state(state)
}
pub async fn bootstrap(config: &crate::runtime::config::ValidatedConfig, pool: &crate::state::database::Pool) -> Result<()> {
	use secrecy::ExposeSecret;
	if config.config.replication.enabled && config.config.replication.initial_primary_site_id != Some(config.config.site_id) {
		return Err(ApiError::new(503, "StandbyReadOnly"));
	}
	let login = config.bootstrap_login.as_ref().ok_or(ApiError::unavailable())?.expose_secret();
	let password = config.bootstrap_password.as_ref().ok_or(ApiError::unavailable())?;
	validation::text(login, 1, 128)?;
	validation::text(password.expose_secret(), 12, 1024)?;
	let hash = Passwords.hash(password.clone()).await.map_err(|_| ApiError::unavailable())?;
	let mut client = pool.get().await.map_err(|_| ApiError::unavailable())?;
	let tx = client.transaction().await?;
	tx.query_one("SELECT hydra.management_guard()", &[]).await?;
	if !tx.query_one("SELECT EXISTS(SELECT 1 FROM ui_user)", &[]).await?.get::<_, bool>(0) {
		let id = Uuid::new_v4();
		tx.execute(
			"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,$2,$2,'full_access','active')",
			&[&id, &login.to_lowercase()],
		)
		.await?;
		tx.execute(
			"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
			&[&id, &hash.expose_secret()],
		)
		.await?;
		tx.execute(
			"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result) VALUES($1,'bootstrap',$2,'user_bootstrap',$3,'success')",
			&[&Uuid::new_v4(), &id, &vec![id]],
		)
		.await?;
		let keyring = KeyRing::parse(config.master_keyring.as_ref().ok_or(ApiError::unavailable())?)?;
		crate::replication::config::capture(&tx, &keyring, "users", id, Uuid::new_v4()).await?;
	}
	crate::state::commit(tx).await?;
	Ok(())
}
