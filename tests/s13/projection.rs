use super::support::Database;
use s3_hydra::state::{
	operations,
	projection::Candidate,
	types::{ObjectKey, OperationKind, Prepare},
};
use uuid::Uuid;

#[tokio::test]
async fn p13_expired_partial_clone_restarts_with_a_new_mvcc_view_and_token() {
	let db = Database::fresh(true).await;
	let operation = Uuid::new_v4();
	let old = Candidate::begin(&db.pool, 1, operation, Uuid::new_v4()).await.unwrap();
	let c = old.pool(&db.pool).get().await.unwrap();
	c.execute(
		"UPDATE hydra.projection_fork SET local_snapshot=pg_current_snapshot() WHERE generation=$1",
		&[&old.generation],
	)
	.await
	.unwrap();
	c.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'incomplete-copy')", &[&Uuid::new_v4()])
		.await
		.unwrap();
	drop(c);
	let key = Uuid::new_v4();
	db.pool
		.get()
		.await
		.unwrap()
		.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'committed-after-old-view')", &[&key])
		.await
		.unwrap();
	db.owner
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE hydra.projection_generation SET lease_until=clock_timestamp()-interval '1 second' WHERE generation=$1",
			&[&old.generation],
		)
		.await
		.unwrap();
	let next = Candidate::begin(&db.pool, 1, operation, Uuid::new_v4())
		.await
		.expect("expired clone must be recoverable without the lost RR transaction");
	assert_eq!(next.generation, old.generation);
	assert!(next.token > old.token);
	assert!(old.pool(&db.pool).get().await.is_err());
	next.clone_local(&db.pool).await.unwrap();
	next.activate(&db.pool).await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert_eq!(c.query_one("SELECT count(*) FROM virtual_bucket", &[]).await.unwrap().get::<_, i64>(0), 1);
	assert_eq!(c.query_one("SELECT id FROM virtual_bucket", &[]).await.unwrap().get::<_, Uuid>(0), key);
}

#[tokio::test]
async fn p13_runtime_identity_view_uses_preserved_global_site_state() {
	let db = super::support::Database::fresh(true).await;
	let candidate = s3_hydra::state::projection::Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4())
		.await
		.unwrap();
	candidate.clone_local(&db.pool).await.unwrap();
	candidate
		.pool(&db.pool)
		.get()
		.await
		.unwrap()
		.execute("UPDATE site SET deleted=true WHERE id=$1", &[&db.context.site])
		.await
		.unwrap();
	candidate.activate(&db.pool).await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert_eq!(c.projection_generation(), Some(2));
	assert!(
		!c.query_one("SELECT EXISTS(SELECT 1 FROM runtime_state WHERE site_id=$1)", &[&db.context.site])
			.await
			.unwrap()
			.get::<_, bool>(0),
		"global installation and site identity must remain authoritative across bank changes"
	);
}

#[tokio::test]
async fn p13_overlay_preserves_authorization_generation_exactly() {
	let db = Database::fresh(true).await;
	let user = Uuid::new_v4();
	let c = db.pool.get().await.unwrap();
	c.execute(
		"INSERT INTO ui_user(id,normalized_login,role,state) VALUES($1,'p13-auth','full_access','active')",
		&[&user],
	)
	.await
	.unwrap();
	c.execute(
		"INSERT INTO local_credential(user_id,password_hash) VALUES($1,'synthetic-phc-before')",
		&[&user],
	)
	.await
	.unwrap();
	drop(c);
	let fork = Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	fork.clone_local(&db.pool).await.unwrap();
	let c = db.pool.get().await.unwrap();
	c.execute("UPDATE local_credential SET password_hash='synthetic-phc-after' WHERE user_id=$1", &[&user])
		.await
		.unwrap();
	let expected: i64 = c.query_one("SELECT auth_generation FROM ui_user WHERE id=$1", &[&user]).await.unwrap().get(0);
	drop(c);
	fork.catch_up(&db.pool).await.unwrap();
	fork.activate(&db.pool).await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT auth_generation FROM ui_user WHERE id=$1", &[&user])
			.await
			.unwrap()
			.get::<_, i64>(0),
		expected,
		"overlay must preserve the authoritative row image without triggering the password generation twice"
	);
}

#[tokio::test]
async fn p13_local_fork_preserves_operations_and_concurrent_changes() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let c = db.pool.get().await.unwrap();
	c.execute(
		"INSERT INTO virtual_bucket(id,client_name,inventory_complete) VALUES($1,'p13-before',true)",
		&[&bucket],
	)
	.await
	.unwrap();
	c.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'time_order','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	drop(c);
	let request = Prepare {
		id: Uuid::new_v4(),
		bucket,
		key: ObjectKey::new(b"image.jpg".to_vec()).unwrap(),
		site: db.context.site,
		owner: Uuid::new_v4(),
		kind: OperationKind::Put,
		request_digest: [7; 32],
		expected_parents: vec![],
	};
	let lease = operations::prepare(&db.pool, &request, 60_000).await.unwrap();
	let fork = Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	fork.clone_local(&db.pool).await.unwrap();
	let c = db.pool.get().await.unwrap();
	c.execute("UPDATE virtual_bucket SET client_name='p13-after' WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	c.execute(
		"INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p13-arrived-during-recovery')",
		&[&Uuid::new_v4()],
	)
	.await
	.unwrap();
	drop(c);
	assert!(fork.catch_up(&db.pool).await.unwrap() > 0);
	fork.activate(&db.pool).await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert_eq!(c.projection_generation(), Some(2));
	assert_eq!(
		c.query_one("SELECT client_name FROM virtual_bucket WHERE id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, String>(0),
		"p13-after"
	);
	assert_eq!(c.query_one("SELECT count(*) FROM virtual_bucket", &[]).await.unwrap().get::<_, i64>(0), 2);
	assert_eq!(
		c.query_one("SELECT id FROM operation WHERE id=$1", &[&lease.operation])
			.await
			.unwrap()
			.get::<_, Uuid>(0),
		lease.operation
	);
	assert_eq!(
		c.query_one("SELECT token FROM object_lease WHERE operation_id=$1", &[&lease.operation])
			.await
			.unwrap()
			.get::<_, i64>(0),
		lease.token
	);
}

#[tokio::test]
async fn p13_candidate_allocation_is_cas_and_idempotent() {
	let db = Database::fresh(true).await;
	let c = db.pool.get().await.unwrap();
	let operation = Uuid::new_v4();
	let worker = Uuid::new_v4();
	let begin = async |expected: i64| {
		c.query_one("SELECT hydra.hydra_begin_projection($1,$2,$3)", &[&expected, &operation, &worker])
			.await
	};
	assert_eq!(begin(1i64).await.unwrap().get::<_, i64>(0), 2);
	assert_eq!(begin(1i64).await.unwrap().get::<_, i64>(0), 2);
	assert_eq!(
		c.query_one("SELECT active_generation,capture_generation FROM hydra.projection_state", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	let second = c
		.query_one("SELECT hydra.hydra_begin_projection($1,$2,$3)", &[&1i64, &Uuid::new_v4(), &worker])
		.await
		.unwrap_err();
	assert_eq!(second.code().unwrap().code(), "55000");
	let stale = begin(2i64).await.unwrap_err();
	assert_eq!(stale.code().unwrap().code(), "40001");
}

#[tokio::test]
async fn p13_recycling_refuses_a_pin_on_the_retired_bank() {
	let db = Database::fresh(true).await;
	let old = db.pool.get().await.unwrap();
	let mut owner = db.owner.get().await.unwrap();
	let tx = owner.transaction().await.unwrap();
	tx.query_one("SELECT pg_advisory_xact_lock(3829910790)", &[]).await.unwrap();
	tx.execute("UPDATE hydra.projection_generation SET state='retired' WHERE generation=1", &[])
		.await
		.unwrap();
	tx.execute("INSERT INTO hydra.projection_generation(generation,slot,state) VALUES(2,2,'active')", &[])
		.await
		.unwrap();
	tx.execute("UPDATE hydra.projection_state SET active_generation=2", &[]).await.unwrap();
	tx.commit().await.unwrap();
	let c = db.pool.get().await.unwrap();
	let error = c
		.query_one("SELECT hydra.hydra_begin_projection($1,$2,$3)", &[&2i64, &Uuid::new_v4(), &Uuid::new_v4()])
		.await
		.unwrap_err();
	assert_eq!(error.code().unwrap().code(), "55000");
	assert_eq!(
		old.query_one("SELECT current_schema()", &[]).await.unwrap().get::<_, String>(0),
		"hydra_projection_1"
	);
}
