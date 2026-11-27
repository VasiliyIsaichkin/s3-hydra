#![deny(unsafe_code)]

#[path = "s13/admin_projection.rs"]
mod admin_projection;
#[path = "s13/api.rs"]
mod api;
#[path = "s13/aux_deadlock.rs"]
mod aux_deadlock;
#[path = "s13/aux_receipts.rs"]
mod aux_receipts;
#[path = "s13/aux_restore.rs"]
mod aux_restore;
#[path = "s13/base_integrity.rs"]
mod base_integrity;
#[path = "s13/blocked_control.rs"]
mod blocked_control;
#[path = "s13/bootstrap.rs"]
mod bootstrap;
#[path = "s13/bootstrap_baseline.rs"]
mod bootstrap_baseline;
#[path = "s13/cache.rs"]
mod cache;
#[path = "s13/compaction.rs"]
mod compaction;
#[path = "s13/epoch_binding.rs"]
mod epoch_binding;
#[path = "shared/control.rs"]
#[allow(dead_code)]
mod fixture_control;
#[path = "s13/foreign_aux.rs"]
mod foreign_aux;
#[path = "s13/frontier.rs"]
mod frontier;
#[path = "s13/join.rs"]
mod join;
#[path = "s13/journal_rejoin.rs"]
mod journal_rejoin;
#[path = "s13/local_multipart.rs"]
mod local_multipart;
#[path = "s13/manifest_contract.rs"]
mod manifest_contract;
#[path = "s13/merge.rs"]
mod merge;
#[path = "s13/native_cutover.rs"]
mod native_cutover;
#[path = "s13/network.rs"]
mod network;
#[path = "s13/normal_connector.rs"]
mod normal_connector;
#[path = "s13/observer_contract.rs"]
mod observer_contract;
#[path = "s13/observer_snapshot.rs"]
mod observer_snapshot;
#[path = "s13/operations.rs"]
mod operations;
#[path = "s13/pair.rs"]
mod pair;
#[path = "s13/peer_server.rs"]
mod peer_server;
#[path = "s13/projection.rs"]
mod projection;
#[path = "s13/receipts.rs"]
mod receipts;
#[path = "s13/reconcile.rs"]
mod reconcile;
#[path = "s13/reconcile_faults.rs"]
mod reconcile_faults;
#[path = "s13/recovery_controls.rs"]
mod recovery_controls;
#[path = "s13/recovery_gaps.rs"]
mod recovery_gaps;
#[path = "s13/replacement.rs"]
mod replacement;
#[path = "s13/retired.rs"]
mod retired;
#[path = "s13/retired_policy.rs"]
mod retired_policy;
#[path = "s13/retired_receipt.rs"]
mod retired_receipt;
#[path = "s13/s3_history.rs"]
mod s3_history;
#[path = "s13/s3_policies.rs"]
mod s3_policies;
#[path = "s13/s3_preview.rs"]
mod s3_preview;
#[path = "s13/s3_reconstruction.rs"]
mod s3_reconstruction;
#[path = "s13/scale.rs"]
mod scale;
#[path = "s13/snapshot.rs"]
mod snapshot;
#[path = "s13/snapshot_lifecycle.rs"]
mod snapshot_lifecycle;
#[path = "s13/snapshot_native.rs"]
mod snapshot_native;
#[path = "s11/support.rs"]
#[allow(dead_code)]
mod support;
#[path = "s13/third_origin.rs"]
mod third_origin;
#[path = "s13/transfer.rs"]
mod transfer;
#[path = "s13/worker.rs"]
mod worker;

#[tokio::test]
async fn p13_projection_generation_is_durable_and_not_a_key_counter() {
	let db = support::Database::fresh(true).await;
	let conn = db.pool.get().await.unwrap();
	let row = conn
		.query_one("SELECT active_generation FROM projection_state WHERE singleton", &[])
		.await
		.expect("P13 must have a durable installation projection generation");
	assert_eq!(row.get::<_, i64>(0), 1);
	assert!(conn.execute("UPDATE projection_state SET active_generation=0", &[]).await.is_err());
	let one = conn
		.query_one("SELECT active_generation FROM projection_state WHERE singleton", &[])
		.await
		.unwrap();
	assert_eq!(one.get::<_, i64>(0), 1);
}

#[tokio::test]
async fn p13_runtime_pool_binds_an_isolated_projection_bank() {
	let db = support::Database::fresh(true).await;
	let conn = db.pool.get().await.unwrap();
	let schema: String = conn.query_one("SELECT current_schema()::text", &[]).await.unwrap().get(0);
	assert_eq!(
		schema, "hydra_projection_1",
		"ordinary SQL must resolve to the pinned active projection, not a shared mutable table"
	);
	let bucket = uuid::Uuid::new_v4();
	conn.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'generation-only-active')", &[&bucket])
		.await
		.unwrap();
	let count: i64 = conn
		.query_one("SELECT count(*)::bigint FROM hydra_projection_2.virtual_bucket", &[])
		.await
		.unwrap()
		.get(0);
	assert_eq!(count, 0, "staging cannot see a partially copied active catalog");
	assert!(
		conn.batch_execute("CREATE TABLE forbidden_ddl(id int)").await.is_err(),
		"runtime must remain without DDL privilege"
	);
}

#[tokio::test]
async fn p13_old_client_cannot_write_after_projection_switch() {
	let db = support::Database::fresh(true).await;
	let old = db.pool.get().await.unwrap();
	let mut owner = db.owner.get().await.unwrap();
	let tx = owner.transaction().await.unwrap();
	tx.execute("INSERT INTO projection_generation(generation,slot,state) VALUES(2,2,'verified')", &[])
		.await
		.unwrap();
	tx.execute("UPDATE projection_generation SET state='retired' WHERE generation=1", &[])
		.await
		.unwrap();
	tx.execute("UPDATE projection_generation SET state='active' WHERE generation=2", &[])
		.await
		.unwrap();
	tx.execute("UPDATE projection_state SET active_generation=2 WHERE singleton", &[])
		.await
		.unwrap();
	tx.commit().await.unwrap();
	let error = old
		.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'stale-writer')", &[&uuid::Uuid::new_v4()])
		.await
		.unwrap_err();
	assert_eq!(
		error.code().unwrap().code(),
		"40001",
		"a checked-out old client cannot change a retired projection"
	);
	let current = db.pool.get().await.unwrap();
	assert_eq!(current.projection_generation(), Some(2));
	current
		.execute(
			"INSERT INTO virtual_bucket(id,client_name) VALUES($1,'current-writer')",
			&[&uuid::Uuid::new_v4()],
		)
		.await
		.unwrap();
	let count: i64 = current.query_one("SELECT count(*)::bigint FROM virtual_bucket", &[]).await.unwrap().get(0);
	assert_eq!(count, 1);
}

#[tokio::test]
async fn p13_staging_requires_current_owner_token_not_only_operation_id() {
	let db = support::Database::fresh(true).await;
	let operation = uuid::Uuid::new_v4();
	let worker = uuid::Uuid::new_v4();
	let owner = db.owner.get().await.unwrap();
	owner.execute("INSERT INTO projection_generation(generation,slot,state,recovery_operation_id,owner_instance,lease_token,lease_until) VALUES(2,2,'building',$1,$2,7,clock_timestamp()+interval '5 minutes')", &[&operation,&worker]).await.unwrap();
	let raw = db.pool.get().await.unwrap().into_owned();
	assert!(
		raw.query_one("SELECT hydra.hydra_bind_projection(2,$1)", &[&operation]).await.is_err(),
		"knowing the recovery operation is not a worker grant"
	);
	let bank: i16 = raw
		.query_one("SELECT hydra.hydra_bind_projection(2,$1,$2,7)", &[&operation, &worker])
		.await
		.unwrap()
		.get(0);
	assert_eq!(bank, 2);
	raw.execute(
		"INSERT INTO virtual_bucket(id,client_name) VALUES($1,'permitted-staging')",
		&[&uuid::Uuid::new_v4()],
	)
	.await
	.unwrap();
	owner
		.execute("UPDATE projection_generation SET lease_token=8 WHERE generation=2", &[])
		.await
		.unwrap();
	let stale = raw.execute("UPDATE virtual_bucket SET client_name=client_name", &[]).await.unwrap_err();
	assert_eq!(
		stale.code().unwrap().code(),
		"40001",
		"a bound client cannot retain a grant after ownership advances"
	);
	assert!(db.pool.for_projection(2, operation, worker, 7).get().await.is_err());
	let current = db.pool.for_projection(2, operation, worker, 8).get().await.unwrap();
	owner
		.execute(
			"UPDATE projection_generation SET lease_until=clock_timestamp()-interval '1 second' WHERE generation=2",
			&[],
		)
		.await
		.unwrap();
	let expired = current.execute("UPDATE virtual_bucket SET client_name=client_name", &[]).await.unwrap_err();
	assert_eq!(expired.code().unwrap().code(), "40001");
}

#[tokio::test]
async fn p13_writer_waits_for_switch_without_holding_generation_row() {
	let db = support::Database::fresh(true).await;
	let writer = db.pool.get().await.unwrap();
	let pid: i32 = writer.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
	let mut owner = db.owner.get().await.unwrap();
	let tx = owner.transaction().await.unwrap();
	tx.query_one("SELECT pg_advisory_xact_lock(3829910790)", &[]).await.unwrap();
	let pending = tokio::spawn(async move {
		writer
			.execute(
				"INSERT INTO virtual_bucket(id,client_name) VALUES($1,'writer-after-switch-barrier')",
				&[&uuid::Uuid::new_v4()],
			)
			.await
	});
	tokio::time::timeout(std::time::Duration::from_secs(3), async {
		loop {
			let waiting: bool = tx
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=$1 AND locktype='advisory' AND NOT granted)",
					&[&pid],
				)
				.await
				.unwrap()
				.get(0);
			if waiting {
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await
	.expect("writer must reach the deterministic switch barrier");
	let lock = tx
		.query_one("SELECT generation FROM hydra.projection_generation WHERE generation=1 FOR UPDATE NOWAIT", &[])
		.await;
	tx.rollback().await.unwrap();
	pending.await.unwrap().unwrap();
	assert!(lock.is_ok(), "waiting writer must not hold a row needed by the switch transaction");
}

#[tokio::test]
async fn p13_staging_client_cannot_write_when_its_bank_becomes_active() {
	let db = support::Database::fresh(true).await;
	let operation = uuid::Uuid::new_v4();
	let worker = uuid::Uuid::new_v4();
	let mut owner = db.owner.get().await.unwrap();
	owner.execute("INSERT INTO projection_generation(generation,slot,state,recovery_operation_id,owner_instance,lease_token,lease_until) VALUES(2,2,'building',$1,$2,7,clock_timestamp()+interval '5 minutes')", &[&operation,&worker]).await.unwrap();
	let staging = db.pool.for_projection(2, operation, worker, 7).get().await.unwrap();
	staging
		.execute(
			"INSERT INTO virtual_bucket(id,client_name) VALUES($1,'staging-before-activation')",
			&[&uuid::Uuid::new_v4()],
		)
		.await
		.unwrap();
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
	let error = staging
		.execute("UPDATE virtual_bucket SET client_name=client_name", &[])
		.await
		.expect_err("staging permission must not turn into an active writer grant");
	assert_eq!(error.code().unwrap().code(), "40001");
	assert!(db.pool.for_projection(2, operation, worker, 7).get().await.is_err());
	let active = db.pool.get().await.unwrap();
	assert_eq!(
		active
			.query_one("SELECT count(*)::bigint FROM virtual_bucket", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
}
