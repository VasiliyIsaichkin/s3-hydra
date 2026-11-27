use super::support::Database;
use s3_hydra::{
	recovery::snapshot::{self, ExportRequest, Limits},
	replication::journal,
	runtime::config::{CommandKind, Config},
	state::{database, projection::Candidate},
};
use uuid::Uuid;

fn request(db: &Database) -> ExportRequest {
	ExportRequest {
		context: db.context,
		operation: Uuid::new_v4(),
		recipient: db.secondary,
		worker: Uuid::new_v4(),
		limits: Limits::default(),
	}
}

#[tokio::test]
async fn p13_activation_retry_resolves_the_durable_result_without_switching_twice() {
	let db = Database::fresh(true).await;
	let candidate = Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&db.pool).await.unwrap();
	candidate.activate(&db.pool).await.unwrap();
	candidate.activate(&db.pool).await.unwrap();
	assert_eq!(db.pool.get().await.unwrap().projection_generation(), Some(2));
}

#[tokio::test]
async fn p13_snapshot_export_uses_no_more_than_two_pg_connections() {
	let db = Database::fresh(true).await;
	let text = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap();
	let config = Config::parse(&text).unwrap().validate(CommandKind::Serve).unwrap();
	let pool = database::pool(&config.config.database, config.postgres_dsn.as_ref().unwrap(), 2).unwrap();
	let manifest = snapshot::export(&pool, &request(&db)).await.unwrap();
	assert!(manifest.total_chunks > 0);
	assert!(pool.status().size <= 2);
}

#[tokio::test]
async fn p13_clone_releases_the_writer_connection_while_waiting_on_its_reader() {
	let db = Database::fresh(true).await;
	let config = Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap())
		.unwrap()
		.validate(CommandKind::Serve)
		.unwrap();
	let pool = database::pool(&config.config.database, config.postgres_dsn.as_ref().unwrap(), 2).unwrap();
	let candidate = Candidate::begin(&pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	let mut owner = db.owner.get().await.unwrap();
	let barrier = owner.transaction().await.unwrap();
	barrier
		.batch_execute("LOCK TABLE hydra_projection_1.virtual_bucket IN ACCESS EXCLUSIVE MODE")
		.await
		.unwrap();
	let small = pool.clone();
	let pending = tokio::spawn(async move { candidate.clone_local(&small).await });
	tokio::time::timeout(std::time::Duration::from_secs(5), async {
		loop {
			if barrier
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM pg_locks WHERE relation='hydra_projection_1.virtual_bucket'::regclass AND NOT granted)",
					&[],
				)
				.await
				.unwrap()
				.get::<_, bool>(0)
			{
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await
	.unwrap();
	let pulse = tokio::time::timeout(std::time::Duration::from_secs(1), pool.get()).await;
	let available = pulse.is_ok();
	drop(pulse);
	barrier.rollback().await.unwrap();
	pending.await.unwrap().unwrap();
	assert!(
		available,
		"a stalled RR reader must leave the second recovery connection available for lease renewal"
	);
}

#[tokio::test]
async fn p13_failed_export_releases_staging_capacity_and_keeps_source_events() {
	let db = Database::fresh(true).await;
	for _ in 0..20 {
		let mut c = db.pool.get().await.unwrap();
		let tx = c.transaction().await.unwrap();
		let id = Uuid::new_v4();
		let (payload, clock) = db.payload(id);
		journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
			.await
			.unwrap();
		tx.commit().await.unwrap();
	}
	let mut req = request(&db);
	req.limits.staging_bytes = 1024;
	assert!(snapshot::export(&db.pool, &req).await.is_err());
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.snapshot_staging_record", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"failed export must release its private staging rows"
	);
	assert_eq!(
		c.query_one("SELECT sum(retained_bytes)::bigint FROM hydra.snapshot_manifest", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
	assert_eq!(c.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get::<_, i64>(0), 20);
	drop(c);
	assert!(snapshot::export(&db.pool, &request(&db)).await.is_ok());
}

#[tokio::test]
async fn p13_export_rejects_a_stored_payload_hash_mismatch() {
	use prost::Message;
	let db = Database::fresh(true).await;
	let id = Uuid::new_v4();
	let (payload, clock) = db.payload(id);
	db.pool.get().await.unwrap().execute("INSERT INTO outbox_event(event_id,producer_id,event_type,payload,payload_hash,payload_format,producer_site,wire_schema,min_reader,enqueue_order,event_clock) VALUES($1,$1,'capability_requirement',$2,$3,'protobuf_event_v1',$4,2,2,nextval('outbox_enqueue_order'),ROW($5::bigint,0::bigint,$4,$1)::action_clock)", &[&id,&payload.encode_to_vec(),&vec![0u8;32],&db.context.site,&clock.utc_ms]).await.unwrap();
	let error = snapshot::export(&db.pool, &request(&db)).await.unwrap_err();
	assert_eq!(error, s3_hydra::state::StateError::Peer("SNAPSHOT_STORED_EVENT_HASH"));
}

#[tokio::test]
async fn p13_export_timeout_marks_the_lost_mvcc_view_unusable_without_waiting_for_cleanup() {
	let db = Database::fresh(true).await;
	let mut owner = db.owner.get().await.unwrap();
	let barrier = owner.transaction().await.unwrap();
	barrier.query_one("SELECT pg_advisory_xact_lock(3829910791)", &[]).await.unwrap();
	let mut r = request(&db);
	r.limits.export_timeout = std::time::Duration::from_secs(1);
	let id = r.operation;
	let pool = db.pool.clone();
	let pending = tokio::spawn(async move { snapshot::export(&pool, &r).await });
	tokio::time::timeout(std::time::Duration::from_secs(1), async {
		loop {
			if barrier
				.query_one("SELECT EXISTS(SELECT 1 FROM hydra.snapshot_manifest WHERE recovery_operation_id=$1)", &[&id])
				.await
				.unwrap()
				.get::<_, bool>(0)
			{
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await
	.unwrap();
	let error = tokio::time::timeout(std::time::Duration::from_secs(3), pending)
		.await
		.unwrap()
		.unwrap()
		.unwrap_err();
	assert_eq!(error, s3_hydra::state::StateError::Peer("SNAPSHOT_EXPORT_TIMEOUT"));
	let phase: String = barrier
		.query_one("SELECT lifecycle FROM hydra.snapshot_manifest WHERE recovery_operation_id=$1", &[&id])
		.await
		.unwrap()
		.get(0);
	barrier.rollback().await.unwrap();
	assert_eq!(phase, "failed", "the lost MVCC view must not block a new export as a live builder");
}

#[tokio::test]
async fn p13_export_has_a_bounded_statement_budget_for_a_thousand_metadata_facts() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let bucket = Uuid::new_v4();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p13-statement-budget')", &[&bucket])
		.await
		.unwrap();
	for n in 0..1000 {
		let id = Uuid::new_v4();
		let (mut payload, clock) = db.payload(id);
		if let Some(s3_hydra::replication::event_payload::Record::CapabilityRequirement(v)) = &mut payload.record {
			v.bucket_id = bucket.as_bytes().to_vec();
			v.capability = format!("synthetic_feature_{n}");
			tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,$2,'GetObject',ARRAY['functional_positive'],'first_use',0)", &[&bucket,&v.capability]).await.unwrap();
		}
		journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
			.await
			.unwrap();
	}
	tx.commit().await.unwrap();
	let stats = "SELECT COALESCE(sum(calls),0)::bigint FROM public.pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND userid=(SELECT oid FROM pg_roles WHERE rolname=current_user)";
	let before: i64 = c.query_one(stats, &[]).await.unwrap().get(0);
	drop(c);
	let manifest = snapshot::export(&db.pool, &request(&db)).await.unwrap();
	let after: i64 = db.pool.get().await.unwrap().query_one(stats, &[]).await.unwrap().get(0);
	eprintln!("P13_METADATA_EXPORT_STATEMENTS {}", after - before);
	assert!(manifest.record_count >= 1000);
	assert!(
		after - before <= 500,
		"metadata export used {} statements for1000 facts; per-record round trips are not bounded-page work",
		after - before
	);
}
