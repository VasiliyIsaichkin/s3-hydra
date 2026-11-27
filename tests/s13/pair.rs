use super::support::Database;
use s3_hydra::{
	replication::journal::Context,
	runtime::config::{CommandKind, Config},
	state::{
		self,
		database::{self, Pool},
	},
};
pub struct Peer {
	pub pool: Pool,
	pub context: Context,
	pub config: s3_hydra::runtime::config::ValidatedConfig,
}
impl Peer {
	pub async fn fresh(db: &Database) -> Self {
		Self::fresh_as(db, db.secondary).await
	}
	/// Metadata-only identity fixture. A caller starting mTLS must provide the
	/// matching externally issued certificate; this helper does not invent one.
	pub async fn fresh_as(db: &Database, site: uuid::Uuid) -> Self {
		let path = std::path::PathBuf::from(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap());
		let mut source: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(path.parent().unwrap().join("migration-2.json")).unwrap()).unwrap();
		source["siteId"] = serde_json::json!(site);
		if site != db.secondary {
			source["replication"]["peer"]["sites"]
				.as_array_mut()
				.unwrap()
				.push(serde_json::json!({"id":site,"name":"replacement-metadata-only","endpoint":"https://localhost:31997"}));
		}
		let source = source.to_string();
		let environment = |key: &str| match key {
			"HYDRA_LAB_PG_DSN" => std::env::var("HYDRA_P13_PEER_PG_DSN").ok(),
			"HYDRA_LAB_MIGRATION_DSN" => std::env::var("HYDRA_P13_PEER_MIGRATION_DSN").ok(),
			_ => std::env::var(key).ok(),
		};
		let migration = Config::parse(&source).unwrap().validate_with_env(CommandKind::Migrate, environment).unwrap();
		assert_eq!(migration.config.site_id, site);
		assert_eq!(migration.config.installation_id, db.context.installation);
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
		state::migrations::migrate(&migration).await.unwrap();
		let runtime = Config::parse(&source).unwrap().validate_with_env(CommandKind::Serve, environment).unwrap();
		let pool = database::pool(&runtime.config.database, runtime.postgres_dsn.as_ref().unwrap(), 4).unwrap();
		Self {
			pool,
			config: runtime,
			context: Context { site, ..db.context },
		}
	}
}
