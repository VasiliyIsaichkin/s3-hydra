use super::{pair::Peer, support::Database};
use clap::Parser;
use s3_hydra::runtime::{self, cli::Cli};
use std::path::PathBuf;
use uuid::Uuid;
struct Remove(PathBuf);
impl Drop for Remove {
	fn drop(&mut self) {
		let _ = std::fs::remove_file(&self.0);
	}
}
#[tokio::test]
async fn p13_empty_receiver_joins_explicitly_without_creating_new_users_or_changing_its_identity() {
	let db = Database::fresh(true).await;
	let peer = Peer::fresh(&db).await;
	let source = PathBuf::from(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap());
	let mut cfg: serde_json::Value = serde_json::from_slice(&std::fs::read(source.parent().unwrap().join("migration-2.json")).unwrap()).unwrap();
	cfg["database"]["dsnEnv"] = serde_json::json!("HYDRA_P13_PEER_PG_DSN");
	let file = Remove(source.parent().unwrap().join(format!("p13-join-{}.json", Uuid::new_v4())));
	std::fs::write(&file.0, serde_json::to_vec(&cfg).unwrap()).unwrap();
	let donor = db.context.site.to_string();
	let command = || Cli::try_parse_from(["s3-hydra", "join-peer", "--config", file.0.to_str().unwrap(), "--donor-site", &donor]);
	runtime::run(command().expect("fresh receiver needs explicit join-peer before any account exists"))
		.await
		.unwrap();
	runtime::run(command().unwrap()).await.expect("exact retry resolves the same durable operation");
	let c = peer.pool.get().await.unwrap();
	let r = c
		.query_one("SELECT local_site,remote_site,kind,phase FROM hydra.recovery_operation", &[])
		.await
		.unwrap();
	assert_eq!(r.get::<_, Uuid>(0), peer.context.site);
	assert_eq!(r.get::<_, Uuid>(1), db.context.site);
	assert_eq!(r.get::<_, String>(2), "rejoin_snapshot");
	assert_eq!(r.get::<_, String>(3), "queued");
	assert_eq!(c.query_one("SELECT count(*) FROM ui_user", &[]).await.unwrap().get::<_, i64>(0), 0);
	assert_eq!(
		c.query_one("SELECT site_id FROM peer_local_state", &[]).await.unwrap().get::<_, Uuid>(0),
		peer.context.site
	);
	drop(c);
	let guard = s3_hydra::state::recovery::Guard::new(db.context.installation, peer.context.site, 0);
	guard.configure(&peer.pool, false).await.unwrap();
	assert!(guard.permits_background());
	assert!(guard.permits_native_background());
	assert!(!guard.permits_s3());
}
