use super::support::Database;
use clap::Parser;
use s3_hydra::runtime::{self, cli::Cli};
use uuid::Uuid;

#[tokio::test]
async fn p13_s3_only_explicit_arm_is_persistent_and_does_not_touch_native_or_reuse_old_history() {
	let db = Database::fresh(false).await;
	let file = std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap();
	let command = || Cli::try_parse_from(["s3-hydra", "recover-s3", "--config", &file]);
	let cli = command().expect("S3-only reconstruction requires an explicit fresh-installation command");
	runtime::run(cli).await.unwrap();
	runtime::run(command().unwrap()).await.expect("exact retry stays inert");
	let c = db.pool.get().await.unwrap();
	let row = c
		.query_one("SELECT installation_id,site_id,state FROM hydra.s3_reconstruction", &[])
		.await
		.unwrap();
	assert_eq!(row.get::<_, Uuid>(0), db.context.installation);
	assert_eq!(row.get::<_, Uuid>(1), db.context.site);
	assert_eq!(row.get::<_, String>(2), "inert");
	assert!(!c.query_one("SELECT hydra.native_work_enabled()", &[]).await.unwrap().get::<_, bool>(0));
	assert_eq!(c.query_one("SELECT count(*) FROM mutation_attempt", &[]).await.unwrap().get::<_, i64>(0), 0);
	let guard = s3_hydra::state::recovery::Guard::new(db.context.installation, db.context.site, 0);
	guard.configure(&db.pool, false).await.unwrap();
	assert!(guard.permits_background(), "configuration/accounts/recovery workers stay available");
	assert!(!guard.permits_native_background(), "native workers stay disabled after restart");
}
