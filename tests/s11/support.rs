use s3_hydra::state::database::Pool;
use s3_hydra::{
	replication::{self as p, journal::Context},
	runtime::config::{CommandKind, Config, PeerSite},
	state::{self, database},
};
use std::sync::Arc;
use tokio::sync::{Mutex, OwnedMutexGuard};
use uuid::Uuid;

static DATABASE: std::sync::LazyLock<Arc<Mutex<()>>> = std::sync::LazyLock::new(|| Arc::new(Mutex::new(())));

pub struct Database {
	_guard: OwnedMutexGuard<()>,
	pub pool: Pool,
	pub owner: Pool,
	pub context: Context,
	pub secondary: Uuid,
	pub keyring: Arc<s3_hydra::security::KeyRing>,
}
impl Database {
	pub async fn fresh(enabled: bool) -> Self {
		let guard = DATABASE.clone().lock_owned().await;
		let source = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").expect("owned TLS PG fixture required")).unwrap();
		let mut migration = Config::parse(&source).unwrap().validate(CommandKind::Migrate).unwrap();
		let config = Config::parse(&source).unwrap().validate(CommandKind::Serve).unwrap();
		let owner = database::pool(&migration.config.database, migration.migration_dsn.as_ref().unwrap(), 2).unwrap();
		owner
			.get()
			.await
			.unwrap()
			.batch_execute(
				"DROP SCHEMA IF EXISTS hydra_projection_2 CASCADE; DROP SCHEMA IF EXISTS hydra_projection_1 CASCADE; DROP SCHEMA IF EXISTS hydra CASCADE",
			)
			.await
			.unwrap();
		let secondary = config.config.replication.peer.sites.get(1).map_or_else(Uuid::new_v4, |s| s.id);
		let primary = migration.config.site_id;
		migration.config.replication.enabled = enabled;
		migration.config.replication.initial_primary_site_id = enabled.then_some(primary);
		migration.config.replication.peer.sites = vec![
			PeerSite {
				id: primary,
				name: "site-primary".into(),
				endpoint: "https://localhost:19002".into(),
			},
			PeerSite {
				id: secondary,
				name: "site-secondary".into(),
				endpoint: "https://localhost:19003".into(),
			},
		];
		state::migrations::migrate(&migration).await.unwrap();
		let pool = database::pool(&config.config.database, config.postgres_dsn.as_ref().unwrap(), 4).unwrap();
		let keyring = Arc::new(s3_hydra::security::KeyRing::parse(config.master_keyring.as_ref().unwrap()).unwrap());
		Self {
			_guard: guard,
			context: Context {
				installation: config.config.installation_id,
				site: primary,
				primary,
			},
			secondary,
			pool,
			owner,
			keyring,
		}
	}
	pub fn payload(&self, action: Uuid) -> (p::EventPayload, p::Clock) {
		let clock = p::clock::next(self.context.site, action, None).unwrap();
		(
			p::EventPayload {
				record: Some(p::event_payload::Record::CapabilityRequirement(p::CapabilityRequirement {
					bucket_id: Uuid::new_v4().as_bytes().to_vec(),
					capability: "range".into(),
					operation: "GetObject".into(),
					required_evidence: vec!["functional_positive".into()],
					reason: "first_use".into(),
					evidence_revision_id: vec![],
					first_seen_clock: Some(clock.clone()),
				})),
			},
			clock,
		)
	}
}

pub fn evidence(id: &str) {
	eprintln!("P11_CASE {{\"id\":\"{id}\",\"pass\":true}}");
}
