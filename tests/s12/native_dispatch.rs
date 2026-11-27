use super::support::Database;
use s3_hydra::{
	management::Management,
	objects::{ObjectService, registry::Source, state},
	runtime::config::{CommandKind, Config},
	sources::{Descriptor, Native},
	state::{database::Pools, types::OperationKind},
};
use std::sync::Arc;
use uuid::Uuid;

#[tokio::test]
async fn p12_exact_version_delete_does_not_require_current_head_but_keeps_barrier() {
	let db = Database::fresh(true).await;
	let text = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap();
	let config = Config::parse(&text).unwrap().validate(CommandKind::Serve).unwrap();
	let management = Management::new(&config, db.pool.clone()).await.unwrap();
	let service = ObjectService::new(
		management,
		Pools {
			foreground: db.pool.clone(),
			background: db.pool.clone(),
			management: db.pool.clone(),
		},
		&config.config,
	);
	let bucket = Uuid::new_v4();
	let source = Uuid::new_v4();
	let key = "exact-delete-surviving-head.jpg";
	let current = Uuid::new_v4();
	let control = Uuid::new_v4();
	let hash = vec![1u8; 32];
	let conn = db.pool.get().await.unwrap();
	conn.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'exact-delete-guard')", &[&bucket])
		.await
		.unwrap();
	conn.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	conn.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost:1','https://localhost:1','test','test','path')", &[&source]).await.unwrap();
	drop(conn);
	let lease = state::prepare_kind(&service, bucket, key, [0; 32], OperationKind::DeleteVersion).await.unwrap();
	let mut conn = db.pool.get().await.unwrap();
	let tx = conn.transaction().await.unwrap();
	for (id, kind) in [(current, "put"), (control, "delete_version")] {
		tx.execute(
			"INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site) VALUES($1,$2,$3,$4,$1,$5,$6)",
			&[&id, &bucket, &key.as_bytes(), &hash, &kind, &db.context.site],
		)
		.await
		.unwrap();
	}
	tx.execute(
		"INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state) VALUES($1,$2,$3,$4,'live')",
		&[&bucket, &key.as_bytes(), &hash, &current],
	)
	.await
	.unwrap();
	tx.execute(
		"UPDATE operation SET result_revision_id=$2,state='committed' WHERE id=$1",
		&[&lease.operation, &control],
	)
	.await
	.unwrap();
	let job = Uuid::new_v4();
	tx.execute("INSERT INTO repair_job(id,revision_id,destination_source_id,kind,state,lease_owner,lease_token,lease_until,work_origin) VALUES($1,$2,$3,'delete_version','leased',$4,1,clock_timestamp()+interval '60 seconds','incoming')", &[&job,&control,&source,&service.instance]).await.unwrap();
	tx.commit().await.unwrap();
	drop(conn);
	// No request is sent: the native client only supplies the normal Source type.
	let source = Source {
		projection: 1,
		id: source,
		native: Arc::new(
			Native::new_data(
				&Descriptor {
					endpoint: "https://localhost:1".into(),
					bucket: "test".into(),
					region: "test".into(),
					path_style: true,
				},
				"fixture",
				secrecy::SecretString::from("fixture"),
				None,
			)
			.unwrap(),
		),
		config: 0,
		credential: 0,
	};
	let attempt = state::attempt(&service, &lease, &source).await.unwrap();
	let guard: Option<Uuid> = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT selection_guard FROM mutation_attempt WHERE id=$1", &[&attempt])
		.await
		.unwrap()
		.get(0);
	assert!(guard.is_none(), "an exact native VersionId is independent of the selected logical head");
	state::phase(&service, attempt, "publish_armed", None).await.unwrap();
	let conn = db.pool.get().await.unwrap();
	conn.execute("UPDATE mutation_attempt SET request_phase='aborted' WHERE id=$1", &[&attempt])
		.await
		.unwrap();
	drop(conn);

	for kind in ["select_current", "delete", "repair"] {
		let conn = db.pool.get().await.unwrap();
		conn.execute("UPDATE repair_job SET kind=$2 WHERE id=$1", &[&job, &kind]).await.unwrap();
		drop(conn);
		let attempt = state::attempt(&service, &lease, &source).await.unwrap();
		assert!(
			state::phase(&service, attempt, "publish_armed", None).await.is_err(),
			"{kind} keeps its current-head guard"
		);
		let conn = db.pool.get().await.unwrap();
		assert_eq!(
			conn.query_one("SELECT request_phase FROM mutation_attempt WHERE id=$1", &[&attempt])
				.await
				.unwrap()
				.get::<_, String>(0),
			"prepared"
		);
		conn.execute("UPDATE mutation_attempt SET request_phase='aborted' WHERE id=$1", &[&attempt])
			.await
			.unwrap();
	}
	let mut conn = db.pool.get().await.unwrap();
	let tx = conn.transaction().await.unwrap();
	tx.execute("UPDATE repair_job SET kind='delete_version' WHERE id=$1", &[&job]).await.unwrap();
	let barrier = Uuid::new_v4();
	tx.execute("INSERT INTO bucket_policy_barrier(id,bucket_id,coordinator,policy_revision,source_hash,roster_hash,desired_hash,state) VALUES($1,$2,$3,$4,$5,$5,$5,'preparing')", &[&barrier,&bucket,&db.context.site,&Uuid::new_v4(),&hash]).await.unwrap();
	tx.execute("INSERT INTO bucket_barrier_slot(bucket_id,barrier_id) VALUES($1,$2)", &[&bucket, &barrier])
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(conn);
	let attempt = state::attempt(&service, &lease, &source).await.unwrap();
	assert!(
		state::phase(&service, attempt, "publish_armed", None).await.is_err(),
		"an active policy barrier still blocks exact delete"
	);
}
