use super::support::Database;
use s3_hydra::{
	management::{Management, keys},
	objects::ObjectService,
	runtime::config::{CommandKind, Config},
	state::database::Pools,
};
use serde_json::json;
use std::sync::Arc;
use uuid::Uuid;

pub(super) async fn setup() -> (Database, Arc<ObjectService>, Uuid, Uuid, Vec<s3_hydra::objects::registry::Source>) {
	setup_with_source(
		&s3_hydra::sources::Descriptor {
			endpoint: "https://localhost:1".into(),
			bucket: "fixture".into(),
			region: "r1".into(),
			path_style: true,
		},
		"P13-SYNTHETIC-ACCESS",
		"P13-synthetic-provider-canary",
	)
	.await
}

pub(super) async fn setup_with_source(
	descriptor: &s3_hydra::sources::Descriptor,
	access: &str,
	secret: &str,
) -> (Database, Arc<ObjectService>, Uuid, Uuid, Vec<s3_hydra::objects::registry::Source>) {
	setup_inner(descriptor, access, secret, true).await
}
pub(super) async fn legacy() -> (Database, Arc<ObjectService>, Uuid, Uuid, Vec<s3_hydra::objects::registry::Source>) {
	setup_inner(
		&s3_hydra::sources::Descriptor {
			endpoint: "https://localhost:1".into(),
			bucket: "legacy-fixture".into(),
			region: "r1".into(),
			path_style: true,
		},
		"P13-SYNTHETIC-ACCESS",
		"P13-synthetic-provider-canary",
		false,
	)
	.await
}
async fn setup_inner(
	descriptor: &s3_hydra::sources::Descriptor,
	access: &str,
	secret: &str,
	peer: bool,
) -> (Database, Arc<ObjectService>, Uuid, Uuid, Vec<s3_hydra::objects::registry::Source>) {
	let db = Database::fresh(peer).await;
	let text = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap();
	let mut config = Config::parse(&text).unwrap();
	config.replication.enabled = peer;
	let config = config.validate(CommandKind::Serve).unwrap();
	let management = Management::new(&config, db.pool.clone()).await.unwrap();
	let service = ObjectService::new(
		management.clone(),
		Pools {
			foreground: db.pool.clone(),
			background: db.pool.clone(),
			management: db.pool.clone(),
		},
		&config.config,
	);
	let bucket = Uuid::new_v4();
	let source = Uuid::new_v4();
	let profile = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	keys::change(
		&management,
		&tx,
		"credentials",
		"POST",
		profile,
		&json!({"name":"P13 cache fixture","keyPair":{"accessKeyId":access,"secretAccessKey":secret}}),
		None,
	)
	.await
	.unwrap();
	let credential: i64 = tx
		.query_one("SELECT generation::bigint FROM backend_credential WHERE profile_id=$1", &[&profile])
		.await
		.unwrap()
		.get(0);
	tx.execute(
		"INSERT INTO virtual_bucket(id,client_name,inventory_complete) VALUES($1,'p13-cache',true)",
		&[&bucket],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode,effective_versioning) VALUES($1,'time_order','off','never_enabled')",
		&[&bucket],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,config_generation,applied_config_generation,applied_credential_generation) VALUES($1,$4,$4,$5,$6,'path',$2,17,17,$3)", &[&source,&profile,&credential,&descriptor.endpoint,&descriptor.bucket,&descriptor.region]).await.unwrap();
	tx.execute(
		"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state,read_priority) VALUES($1,$2,$3,'active',0)",
		&[&Uuid::new_v4(), &bucket, &source],
	)
	.await
	.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let before = service.registry.sources(&service, bucket).await.unwrap();
	assert_eq!(before[0].native.descriptor.region, descriptor.region);
	(db, service, bucket, profile, before)
}

async fn switched() -> (
	Database,
	Arc<ObjectService>,
	Vec<s3_hydra::objects::registry::Source>,
	Vec<s3_hydra::objects::registry::Source>,
) {
	let (db, service, bucket, profile, before) = setup().await;
	let source = before[0].id;
	let credential = before[0].credential;
	let operation = Uuid::new_v4();
	let worker = Uuid::new_v4();
	let mut owner = db.owner.get().await.unwrap();
	owner.execute("INSERT INTO projection_generation(generation,slot,state,recovery_operation_id,owner_instance,lease_token,lease_until) VALUES(2,2,'building',$1,$2,1,clock_timestamp()+interval '5 minutes')", &[&operation,&worker]).await.unwrap();
	{
		let staging = db.pool.for_projection(2, operation, worker, 1).get().await.unwrap();
		for table in ["encrypted_secret", "key_material", "backend_credential", "virtual_bucket", "bucket_policy"] {
			staging
				.batch_execute(&format!("INSERT INTO hydra_projection_2.{table} SELECT * FROM hydra_projection_1.{table}"))
				.await
				.unwrap();
		}
		staging.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,config_generation,applied_config_generation,applied_credential_generation) VALUES($1,'https://localhost:1','https://localhost:1','fixture','r2','path',$2,17,17,$3)", &[&source,&profile,&credential]).await.unwrap();
		staging
			.batch_execute("INSERT INTO hydra_projection_2.bucket_source SELECT * FROM hydra_projection_1.bucket_source")
			.await
			.unwrap();
	}
	let tx = owner.transaction().await.unwrap();
	tx.query_one("SELECT pg_advisory_xact_lock(3829910790)", &[]).await.unwrap();
	tx.execute("UPDATE projection_generation SET state='retired' WHERE generation=1", &[])
		.await
		.unwrap();
	tx.execute("UPDATE projection_generation SET state='active' WHERE generation=2", &[])
		.await
		.unwrap();
	tx.execute("UPDATE projection_state SET active_generation=2", &[]).await.unwrap();
	tx.commit().await.unwrap();
	let after = service.registry.sources(&service, bucket).await.unwrap();
	drop(owner);
	(db, service, before, after)
}

#[tokio::test]
async fn p13_sdk_cache_does_not_reuse_equal_counters_from_another_projection() {
	let (_db, _service, before, after) = switched().await;
	assert_eq!(
		(before[0].config, before[0].credential),
		(after[0].config, after[0].credential),
		"the fixture intentionally preserves colliding local counters"
	);
	assert_eq!(
		after[0].native.descriptor.region, "r2",
		"a new projection must rebuild the SDK client even when local counters match"
	);
	assert!(!Arc::ptr_eq(&before[0].native, &after[0].native));
}

#[tokio::test]
async fn p13_late_source_feedback_cannot_mutate_a_new_projection() {
	let (db, _service, before, after) = switched().await;
	// This synthetic client points only at a closed loopback socket. An actual
	// SDK connector failure exercises durable pacing feedback without real S3.
	let response = before[0].native.client.head_object().bucket("fixture").key("p13-feedback").send().await;
	assert!(response.is_err());
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM source_backpressure WHERE source_id=$1", &[&after[0].id])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"a stale SDK client's feedback must not create new-projection pacing state"
	);
}

#[tokio::test]
async fn p13_stale_sdk_cannot_prepare_a_native_mutation_after_switch() {
	let (db, service, before, after) = switched().await;
	let bucket: Uuid = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT id FROM virtual_bucket LIMIT 1", &[])
		.await
		.unwrap()
		.get(0);
	let lease = s3_hydra::objects::state::prepare(&service, bucket, "stale-sdk.jpg", [3; 32]).await.unwrap();
	assert!(
		s3_hydra::objects::state::attempt(&service, &lease, &before[0]).await.is_err(),
		"old SDK must not authorize new native work on equal counters"
	);
	assert!(s3_hydra::objects::state::attempt(&service, &lease, &after[0]).await.is_ok());
}
