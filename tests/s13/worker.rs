use super::support::Database;
use s3_hydra::{
	management::Management,
	recovery::{
		operations::{self, Enqueue},
		snapshot::{self, ExportRequest, Limits},
		worker::Worker,
	},
	runtime::config::{CommandKind, Config},
};
use std::sync::Arc;
use uuid::Uuid;

async fn worker(db: &Database) -> Worker {
	let config = Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap())
		.unwrap()
		.validate(CommandKind::Serve)
		.unwrap();
	Worker {
		management: Management::new(&config, db.pool.clone()).await.unwrap(),
		objects: None,
		peer: None,
		memory: Arc::new(tokio::sync::Semaphore::new(32 * 1024 * 1024)),
		instance: Uuid::new_v4(),
	}
}

#[tokio::test]
async fn p13_compaction_worker_drains_multiple_bounded_pages_with_durable_totals() {
	let db = Database::fresh(true).await;
	super::compaction::seed_old(&db, 205).await;
	snapshot::export(
		&db.pool,
		&ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: db.secondary,
			worker: Uuid::new_v4(),
			limits: Limits::default(),
		},
	)
	.await
	.unwrap();
	db.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE peer_state SET acked_seq=205,remote_applied_seq=205", &[])
		.await
		.unwrap();
	let worker = worker(&db).await;
	let id = Uuid::new_v4();
	operations::enqueue(
		&db.pool,
		&Enqueue {
			id,
			local: db.context.site,
			remote: None,
			kind: "compaction".into(),
			expected_generation: 1,
			decision_generation: 1,
			body: serde_json::json!({"reason":"bounded multi-page drain"}),
		},
	)
	.await
	.unwrap();
	for _ in 0..8 {
		worker.pending().await.unwrap();
		let c = db.pool.get().await.unwrap();
		let row = c
			.query_one("SELECT phase,progress FROM hydra.recovery_operation WHERE id=$1", &[&id])
			.await
			.unwrap();
		if row.get::<_, String>(0) == "complete" {
			assert_eq!(
				c.query_one("SELECT count(*) FROM published_event", &[]).await.unwrap().get::<_, i64>(0),
				0,
				"complete cannot mean only the first hundred events were reclaimed"
			);
			assert_eq!(row.get::<_, serde_json::Value>(1)["completedCount"], "205");
			return;
		}
	}
	panic!("bounded GC must make progress and finish all eligible pages");
}

#[tokio::test]
async fn p13_gc_schedule_survives_restart_without_continuous_scans_or_snapshot_spam() {
	let db = Database::fresh(true).await;
	let first = worker(&db).await;
	assert!(!first.pending().await.unwrap());
	let c = db.pool.get().await.unwrap();
	assert!(
		c.query_one(
			"SELECT next_gc_at>clock_timestamp()+interval '3590 seconds' FROM hydra.recovery_schedule WHERE singleton",
			&[]
		)
		.await
		.expect("GC needs one durable next-run deadline shared by all instances")
		.get::<_, bool>(0)
	);
	c.execute(
		"UPDATE hydra.recovery_schedule SET next_gc_at=clock_timestamp()-interval '1 day' WHERE singleton",
		&[],
	)
	.await
	.unwrap();
	drop(c);
	assert!(first.pending().await.unwrap());
	let second = worker(&db).await;
	assert!(!second.pending().await.unwrap());
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.recovery_operation WHERE kind='compaction'", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.recovery_operation WHERE kind='snapshot_export'", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"an empty journal is not a reason for automatic snapshots"
	);
	assert!(
		c.query_one(
			"SELECT next_gc_at>clock_timestamp()+interval '3590 seconds' FROM hydra.recovery_schedule WHERE singleton",
			&[]
		)
		.await
		.unwrap()
		.get::<_, bool>(0)
	);
}

#[tokio::test]
async fn p13_recovery_worker_wakes_at_the_persisted_retry_deadline() {
	let db = Database::fresh(true).await;
	let worker = Arc::new(worker(&db).await);
	let id = Uuid::new_v4();
	operations::enqueue(
		&db.pool,
		&Enqueue {
			id,
			local: db.context.site,
			remote: Some(db.secondary),
			kind: "snapshot_export".into(),
			expected_generation: 1,
			decision_generation: 1,
			body: serde_json::json!({"reason":"scheduled boundary"}),
		},
	)
	.await
	.unwrap();
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE hydra.recovery_operation SET next_attempt_at=clock_timestamp()+interval '500 milliseconds' WHERE id=$1",
			&[&id],
		)
		.await
		.unwrap();
	let wake = Arc::new(tokio::sync::Notify::new());
	let (stop, rx) = tokio::sync::watch::channel(false);
	let task = tokio::spawn(worker.serve(wake, rx));
	let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
		loop {
			let phase: String = db
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&id])
				.await
				.unwrap()
				.get(0);
			if phase == "complete" {
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await;
	stop.send(true).unwrap();
	task.await.unwrap();
	assert!(result.is_ok(), "a known future deadline must not wait for the30s fallback poll");
}

#[tokio::test]
async fn p13_compaction_pin_is_reported_as_blocked_and_success_clears_the_old_error() {
	let db = Database::fresh(true).await;
	let worker = worker(&db).await;
	let candidate = s3_hydra::state::projection::Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4())
		.await
		.unwrap();
	let id = Uuid::new_v4();
	operations::enqueue(
		&db.pool,
		&Enqueue {
			id,
			local: db.context.site,
			remote: None,
			kind: "compaction".into(),
			expected_generation: 1,
			decision_generation: 1,
			body: serde_json::json!({"reason":"pinned test"}),
		},
	)
	.await
	.unwrap();
	worker.pending().await.unwrap();
	let c = db.pool.get().await.unwrap();
	let row = c
		.query_one("SELECT phase,safe_error FROM hydra.recovery_operation WHERE id=$1", &[&id])
		.await
		.unwrap();
	assert_eq!(row.get::<_, String>(0), "blocked", "GC did not run while the recovery pin was held");
	assert_eq!(row.get::<_, Option<String>>(1).as_deref(), Some("RECOVERY_COMPACTION_PINNED"));
	drop(c);
	let owner = db.owner.get().await.unwrap();
	owner
		.execute(
			"UPDATE hydra.projection_generation SET state='failed' WHERE generation=$1",
			&[&candidate.generation],
		)
		.await
		.unwrap();
	owner
		.execute("UPDATE hydra.projection_state SET capture_generation=NULL WHERE singleton", &[])
		.await
		.unwrap();
	owner
		.execute("UPDATE hydra.recovery_operation SET next_attempt_at=clock_timestamp() WHERE id=$1", &[&id])
		.await
		.unwrap();
	drop(owner);
	worker.pending().await.unwrap();
	let row = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT phase,safe_error FROM hydra.recovery_operation WHERE id=$1", &[&id])
		.await
		.unwrap();
	assert_eq!(row.get::<_, String>(0), "complete");
	assert_eq!(row.get::<_, Option<String>>(1), None);
}

#[tokio::test]
async fn p13_worker_reclaims_a_lost_export_without_discarding_a_resumable_import() {
	let (db, manifest, request) = super::transfer::fixture().await;
	let import = snapshot::import::Import::begin(&db.pool, &request, &manifest).await.unwrap();
	let chunk = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), 0)
		.await
		.unwrap()
		.unwrap();
	import.accept(&db.pool, &chunk).await.unwrap();
	let id = Uuid::new_v4();
	let c = db.pool.get().await.unwrap();
	c.execute(
		"UPDATE hydra.snapshot_manifest SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1",
		&[&import.id],
	)
	.await
	.unwrap();
	c.execute("INSERT INTO hydra.snapshot_manifest(id,site_id,epoch,barrier,schema_version,chunks,protected_frontier,lifecycle,direction,owner_instance,lease_token,lease_until,format_version,retained_bytes) VALUES($1,$2,$3,0,3,'{}','{}','building','export',$4,1,clock_timestamp()-interval '1 second',2,2)", &[&id,&db.context.site,&Uuid::new_v4(),&Uuid::new_v4()]).await.unwrap();
	c.execute(
		"INSERT INTO hydra.snapshot_staging_record(snapshot_id,record_type,producer_site,identity,fragment,header,payload) VALUES($1,1,$2,$3,0,$4,$4)",
		&[&id, &db.context.site, &Uuid::new_v4().as_bytes().to_vec(), &vec![1u8]],
	)
	.await
	.unwrap();
	drop(c);
	let config = Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap())
		.unwrap()
		.validate(CommandKind::Serve)
		.unwrap();
	let worker = Worker {
		management: Management::new(&config, db.pool.clone()).await.unwrap(),
		objects: None,
		peer: None,
		memory: Arc::new(tokio::sync::Semaphore::new(32 * 1024 * 1024)),
		instance: Uuid::new_v4(),
	};
	worker.pending().await.unwrap();
	let c = db.pool.get().await.unwrap();
	let row = c
		.query_one("SELECT lifecycle,retained_bytes FROM hydra.snapshot_manifest WHERE id=$1", &[&id])
		.await
		.unwrap();
	assert_eq!(row.get::<_, String>(0), "failed", "lost RR export must release singleton/capacity");
	assert_eq!(row.get::<_, i64>(1), 0);
	assert_eq!(
		c.query_one("SELECT lifecycle FROM hydra.snapshot_manifest WHERE id=$1", &[&import.id])
			.await
			.unwrap()
			.get::<_, String>(0),
		"building"
	);
	assert_eq!(
		c.query_one("SELECT next_chunk FROM hydra.snapshot_import_state WHERE id=$1", &[&import.id])
			.await
			.unwrap()
			.get::<_, i32>(0),
		1
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.snapshot_staging_record WHERE snapshot_id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
}
#[tokio::test]
async fn p13_snapshot_worker_resolves_a_committed_export_without_exporting_twice() {
	let db = Database::fresh(true).await;
	let source = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap();
	let config = Config::parse(&source).unwrap().validate(CommandKind::Serve).unwrap();
	let state = Management::new(&config, db.pool.clone()).await.unwrap();
	let memory = Arc::new(tokio::sync::Semaphore::new(32 * 1024 * 1024));
	let worker = Worker {
		management: state.clone(),
		objects: None,
		peer: None,
		memory: memory.clone(),
		instance: Uuid::new_v4(),
	};
	let request = |id| Enqueue {
		id,
		local: db.context.site,
		remote: Some(db.secondary),
		kind: "snapshot_export".into(),
		expected_generation: 1,
		decision_generation: 1,
		body: serde_json::json!({"reason":"worker fixture"}),
	};
	let first = Uuid::new_v4();
	operations::enqueue(&db.pool, &request(first)).await.unwrap();
	assert!(worker.pending().await.expect("durable snapshot worker required"));
	let phase: String = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&first])
		.await
		.unwrap()
		.get(0);
	assert_eq!(phase, "complete");
	let second = Uuid::new_v4();
	operations::enqueue(&db.pool, &request(second)).await.unwrap();
	let old = operations::claim(&db.pool, Uuid::new_v4()).await.unwrap().unwrap();
	assert_eq!(old.id, second);
	operations::advance(&db.pool, &old, "export", &serde_json::json!({})).await.unwrap();
	snapshot::export(
		&state.recovery_pool,
		&ExportRequest {
			context: db.context,
			operation: second,
			recipient: db.secondary,
			worker: old.worker,
			limits: Limits::default(),
		},
	)
	.await
	.unwrap();
	// The source snapshot committed, but no job receipt was stored. A different
	// worker resumes this actual durable boundary without a second RR export.
	operations::defer(&db.pool, &old, "TEST_BOUNDARY", std::time::Duration::ZERO).await.unwrap();
	assert!(worker.pending().await.unwrap());
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one(
			"SELECT count(*) FROM hydra.snapshot_manifest WHERE lifecycle='complete' AND direction='export'",
			&[]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		2
	);
	assert_eq!(c.query_one("SELECT count(*) FROM hydra.snapshot_grant", &[]).await.unwrap().get::<_, i64>(0), 2);
	assert_eq!(memory.available_permits(), 32 * 1024 * 1024);
}
