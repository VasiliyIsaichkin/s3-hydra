use super::support::Database;
use clap::Parser;
use s3_hydra::{
	runtime::{self, cli::Cli},
	state::{outbox, types::Event},
};
use std::path::PathBuf;
use uuid::Uuid;

struct ConfigFile(PathBuf);
impl Drop for ConfigFile {
	fn drop(&mut self) {
		let _ = std::fs::remove_file(&self.0);
	}
}

#[tokio::test]
async fn p13_accumulated_bootstrap_is_explicit_fences_old_runtime_and_preserves_legacy_bytes() {
	let db = Database::fresh(false).await;
	let bucket = Uuid::new_v4();
	let legacy = Uuid::new_v4();
	let bytes = br#"{"schemaVersion":1,"legacy":"unchanged"}"#;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'legacy-bootstrap')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'time_order','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	outbox::insert(
		&tx,
		&Event {
			id: legacy,
			producer: legacy,
			kind: "LegacyBootstrapFixture",
			payload: bytes,
		},
	)
	.await
	.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	outbox::publish(&db.pool, 16).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let old = c
		.query_one(
			"SELECT p.epoch,p.canonical_bytes,o.payload,o.payload_hash::bytea FROM published_event p JOIN outbox_event o USING(event_id) WHERE event_id=$1",
			&[&legacy],
		)
		.await
		.unwrap();
	let old_epoch: Uuid = old.get(0);
	drop(c);
	let source = PathBuf::from(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap());
	let mut config: serde_json::Value = serde_json::from_slice(&std::fs::read(&source).unwrap()).unwrap();
	config["database"]["recoveryEpoch"] = serde_json::json!(1);
	let file = ConfigFile(source.parent().unwrap().join(format!("p13-bootstrap-{}.json", Uuid::new_v4())));
	std::fs::write(&file.0, serde_json::to_vec(&config).unwrap()).unwrap();
	let command = || Cli::try_parse_from(["s3-hydra", "bootstrap-peer", "--config", file.0.to_str().unwrap()]);
	let cli = command().expect("populated installation requires an explicit bootstrap-peer command, never implicit migrate backfill");
	runtime::run(cli).await.expect("controlled standalone-to-peer arm");
	runtime::run(command().unwrap()).await.expect("exact retry resolves the same bootstrap");
	let c = db.pool.get().await.unwrap();
	let current = c.query_one("SELECT epoch,last_sequence FROM publication_state", &[]).await.unwrap();
	assert_ne!(current.get::<_, Uuid>(0), old_epoch);
	assert_eq!(current.get::<_, i64>(1), 0);
	let row = c
		.query_one(
			"SELECT p.epoch,p.canonical_bytes,o.payload,o.payload_hash::bytea FROM published_event p JOIN outbox_event o USING(event_id) WHERE event_id=$1",
			&[&legacy],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, Uuid>(0), old_epoch);
	for column in 1..4 {
		assert_eq!(
			row.get::<_, Vec<u8>>(column),
			old.get::<_, Vec<u8>>(column),
			"legacy payload/hash/publication bytes remain unchanged"
		);
	}
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.peer_bootstrap_state WHERE phase='capture_enabled'", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.recovery_operation WHERE kind='bootstrap'", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	assert!(c.query_one("SELECT enabled FROM peer_local_state", &[]).await.unwrap().get::<_, bool>(0));
	let old_runtime = s3_hydra::state::recovery::Guard::new(db.context.installation, db.context.site, 0);
	assert!(
		old_runtime.check(&**c).await.is_err(),
		"old standalone runtime epoch is fenced before resumed mutations"
	);
}
