use super::support::Database;
use s3_hydra::{
	recovery::snapshot::{self, ExportRequest, Limits},
	state::database::Pool,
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
async fn state(pool: &Pool, id: Uuid) -> (String, i64, i64) {
	let c = pool.get().await.unwrap();
	let r = c
		.query_one(
			"SELECT lifecycle,retained_bytes,(SELECT count(*) FROM hydra.snapshot_chunk WHERE snapshot_id=m.id) FROM hydra.snapshot_manifest m WHERE id=$1",
			&[&id],
		)
		.await
		.unwrap();
	(r.get(0), r.get(1), r.get(2))
}

#[tokio::test]
async fn p13_completed_import_is_reclaimed_only_after_semantic_export_and_no_pending_facts() {
	use snapshot::import::Import;
	let (db, manifest, request) = super::transfer::fixture().await;
	let import = Import::begin(&db.pool, &request, &manifest).await.unwrap();
	let source = Uuid::from_slice(&manifest.snapshot_id).unwrap();
	for n in 0..manifest.total_chunks {
		import
			.accept(&db.pool, &snapshot::read_chunk(&db.pool, source, n).await.unwrap().unwrap())
			.await
			.unwrap();
	}
	import.finish(&db.pool, &db.keyring).await.unwrap();
	let c = db.pool.get().await.unwrap();
	c.execute(
		"INSERT INTO hydra.snapshot_pin(snapshot_id,kind,pin_id) VALUES($1,'semantic_base',$1)",
		&[&import.id],
	)
	.await
	.unwrap();
	drop(c);
	for _ in 0..4 {
		snapshot::maintenance::step(&db.pool).await.unwrap();
	}
	assert_eq!(state(&db.pool, import.id).await.0, "complete");
	snapshot::export(&db.pool, &self::request(&db)).await.unwrap();
	for _ in 0..4 {
		snapshot::maintenance::step(&db.pool).await.unwrap();
	}
	assert_eq!(
		state(&db.pool, import.id).await.0,
		"complete",
		"uncompleted rejoin must remain resumable even after another export"
	);
	let operation = s3_hydra::recovery::operations::Enqueue {
		id: request.operation,
		local: db.context.site,
		remote: Some(db.secondary),
		kind: "rejoin_snapshot".into(),
		expected_generation: 1,
		decision_generation: 1,
		body: serde_json::json!({}),
	};
	s3_hydra::recovery::operations::enqueue(&db.pool, &operation).await.unwrap();
	db.pool.get().await.unwrap().execute("UPDATE hydra.recovery_operation SET phase='complete',progress=jsonb_build_object('importId',$2::text,'s3Reconciled',true,'checkpointAcked',true) WHERE id=$1", &[&request.operation,&import.id.to_string()]).await.unwrap();
	let pending = Uuid::new_v4();
	db.pool.get().await.unwrap().execute("INSERT INTO hydra.snapshot_projection_record(generation,snapshot_id,producer_site,event_id,epoch,sequence,source_applied,state) VALUES(1,$1,$2,$3,$4,1,false,'pending')", &[&import.id,&db.context.site,&pending,&Uuid::from_slice(&manifest.journal_epoch).unwrap()]).await.unwrap();
	for _ in 0..4 {
		snapshot::maintenance::step(&db.pool).await.unwrap();
	}
	assert_eq!(
		state(&db.pool, import.id).await.0,
		"complete",
		"pending semantic facts pin an otherwise completed import"
	);
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"DELETE FROM hydra.snapshot_projection_record WHERE snapshot_id=$1 AND event_id=$2",
			&[&import.id, &pending],
		)
		.await
		.unwrap();
	for _ in 0..16 {
		snapshot::maintenance::step(&db.pool).await.unwrap();
	}
	assert_eq!(
		state(&db.pool, import.id).await,
		("retired".into(), 0, 0),
		"subsumed completed import must release bounded staging capacity"
	);
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM hydra.snapshot_staging_record WHERE snapshot_id=$1", &[&import.id])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
	assert!(
		Import::begin(&db.pool, &request, &manifest).await.is_err(),
		"retired transfer is not revived by an old retry"
	);
}

#[tokio::test]
async fn p13_superseded_unpinned_export_releases_chunks_and_capacity_without_retiring_latest_base() {
	let db = Database::fresh(true).await;
	let first = snapshot::export(&db.pool, &request(&db)).await.unwrap();
	let first = Uuid::from_slice(&first.snapshot_id).unwrap();
	let latest = snapshot::export(&db.pool, &request(&db)).await.unwrap();
	let latest = Uuid::from_slice(&latest.snapshot_id).unwrap();
	assert!(state(&db.pool, first).await.1 > 0);
	for _ in 0..12 {
		snapshot::maintenance::step(&db.pool).await.unwrap();
	}
	assert_eq!(
		state(&db.pool, first).await,
		("retired".into(), 0, 0),
		"superseded transport must not consume staging capacity forever"
	);
	assert_eq!(state(&db.pool, latest).await.0, "complete");
	assert!(state(&db.pool, latest).await.1 > 0);
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM hydra.snapshot_pin WHERE kind='semantic_base' AND snapshot_id=$1",
				&[&latest]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
}

#[tokio::test]
async fn p13_export_pins_each_semantic_base_until_its_new_manifest_is_sealed() {
	let db = Database::fresh(true).await;
	let first = snapshot::export(&db.pool, &request(&db)).await.unwrap();
	let first = Uuid::from_slice(&first.snapshot_id).unwrap();
	let mut owner = db.owner.get().await.unwrap();
	let block = owner.transaction().await.unwrap();
	block.batch_execute("LOCK TABLE hydra.snapshot_chunk IN ACCESS EXCLUSIVE MODE").await.unwrap();
	let pool = db.pool.clone();
	let request = request(&db);
	let task = tokio::spawn(async move { snapshot::export(&pool, &request).await });
	let pinned = tokio::time::timeout(std::time::Duration::from_secs(3), async {
		loop {
			let n: i64 = db
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT count(*) FROM hydra.snapshot_pin WHERE snapshot_id=$1 AND kind='export_base'", &[&first])
				.await
				.unwrap()
				.get(0);
			if n == 1 {
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await;
	block.rollback().await.unwrap();
	let result = task.await.unwrap();
	assert!(pinned.is_ok(), "base must be pinned before its chunk reads can block");
	result.unwrap();
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM hydra.snapshot_pin WHERE kind='export_base'", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"seal releases temporary base pins"
	);
}

#[tokio::test]
async fn p13_final_checkpoint_releases_old_export_and_its_lost_reply_can_be_retried_after_retirement() {
	use s3_hydra::{recovery::snapshot::grant, replication::RecoveryControlRequest};
	let db = Database::fresh(true).await;
	let request = request(&db);
	let operation = request.operation;
	let first = snapshot::export(&db.pool, &request).await.unwrap();
	let first_id = Uuid::from_slice(&first.snapshot_id).unwrap();
	let ticket = grant::issue(&db.pool, db.context, first_id, operation, db.secondary, 1).await.unwrap();
	snapshot::export(&db.pool, &self::request(&db)).await.unwrap();
	for _ in 0..4 {
		snapshot::maintenance::step(&db.pool).await.unwrap();
	}
	assert_eq!(state(&db.pool, first_id).await.0, "complete", "unacknowledged grant pins old export");
	let mut value = RecoveryControlRequest {
		installation_id: db.context.installation.as_bytes().to_vec(),
		sender_site_id: db.secondary.as_bytes().to_vec(),
		recovery_operation_id: operation.as_bytes().to_vec(),
		decision_generation: 1,
		grant_id: ticket.as_bytes().to_vec(),
		snapshot_id: first.snapshot_id.clone(),
		manifest_sha256: first.manifest_sha256.clone(),
		recipient_generation: 2,
		s3_reconciled: true,
		complete: true,
		recipient_journal_epoch: Uuid::new_v4().as_bytes().to_vec(),
		..Default::default()
	};
	assert!(grant::checkpoint(&db.pool, db.context, db.secondary, &value).await.unwrap().completed);
	for _ in 0..12 {
		snapshot::maintenance::step(&db.pool).await.unwrap();
	}
	assert_eq!(
		state(&db.pool, first_id).await,
		("retired".into(), 0, 0),
		"durable final ACK releases transfer pins, not semantic history"
	);
	let owner = Uuid::new_v4();
	let token = s3_hydra::replication::connector::claim(&db.pool, db.secondary, owner, std::time::Duration::from_secs(15))
		.await
		.unwrap()
		.unwrap();
	let epoch = Uuid::from_slice(&first.journal_epoch).unwrap();
	let checkpoint = s3_hydra::replication::CheckpointFrontier {
		projection_generation: 2,
		manifest_sha256: first.manifest_sha256.clone(),
		..Default::default()
	};
	s3_hydra::replication::connector::acknowledge(
		&db.pool,
		db.secondary,
		owner,
		token,
		s3_hydra::replication::connector::RemoteAck {
			epoch,
			received: 0,
			applied: 0,
			checkpoint: Some(&checkpoint),
		},
	)
	.await
	.expect("retiring acknowledged chunks must not invalidate the durable frontier used by normal delivery");
	assert!(
		grant::checkpoint(&db.pool, db.context, db.secondary, &value).await.unwrap().completed,
		"a lost final reply is resolved from durable scoped ACK without reopening transfer"
	);
	value.recipient_generation = 3;
	assert!(
		grant::checkpoint(&db.pool, db.context, db.secondary, &value).await.is_err(),
		"changed retry is not the old durable receipt"
	);
}

#[tokio::test]
async fn p13_scoped_snapshot_grant_can_be_renewed_after_idle_without_reexporting_or_reviving_revoke() {
	use s3_hydra::recovery::snapshot::grant;
	let db = Database::fresh(true).await;
	let request = request(&db);
	let m = snapshot::export(&db.pool, &request).await.unwrap();
	let snapshot = Uuid::from_slice(&m.snapshot_id).unwrap();
	let ticket = grant::issue(&db.pool, db.context, snapshot, request.operation, db.secondary, 1).await.unwrap();
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE hydra.snapshot_grant SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1",
			&[&ticket],
		)
		.await
		.unwrap();
	assert!(
		grant::authorize(&db.pool, db.context, db.secondary, ticket, request.operation, snapshot)
			.await
			.is_err(),
		"an expired bearer alone cannot renew access"
	);
	assert_eq!(
		grant::issue(&db.pool, db.context, snapshot, request.operation, db.secondary, 1).await.unwrap(),
		ticket
	);
	assert!(
		grant::authorize(&db.pool, db.context, db.secondary, ticket, request.operation, snapshot)
			.await
			.is_ok(),
		"same durable decision can resume after idle without a new export"
	);
	db.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE hydra.snapshot_grant SET revoked=true WHERE id=$1", &[&ticket])
		.await
		.unwrap();
	assert!(
		grant::issue(&db.pool, db.context, snapshot, request.operation, db.secondary, 1).await.is_err(),
		"renewal cannot undo explicit revoke"
	);
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM hydra.snapshot_manifest", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
}
