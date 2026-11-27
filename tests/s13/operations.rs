use super::support::Database;
use s3_hydra::recovery::operations::{self, Enqueue};
use uuid::Uuid;
#[tokio::test]
async fn p13_recovery_operations_are_idempotent_cas_and_owner_fenced() {
	let db = Database::fresh(true).await;
	let mut req = Enqueue {
		id: Uuid::new_v4(),
		local: db.context.site,
		remote: Some(db.secondary),
		kind: "rejoin_snapshot".into(),
		expected_generation: 1,
		decision_generation: 1,
		body: serde_json::json!({"reason":"local fixture recovery"}),
	};
	assert_eq!(operations::enqueue(&db.pool, &req).await.unwrap(), req.id);
	assert_eq!(operations::enqueue(&db.pool, &req).await.unwrap(), req.id);
	req.body["reason"] = "changed request".into();
	assert!(operations::enqueue(&db.pool, &req).await.is_err());
	let owner = Uuid::new_v4();
	let old = operations::claim(&db.pool, owner).await.unwrap().unwrap();
	assert_eq!(old.id, req.id);
	assert!(operations::claim(&db.pool, Uuid::new_v4()).await.unwrap().is_none());
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE hydra.recovery_operation SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1",
			&[&req.id],
		)
		.await
		.unwrap();
	let new = operations::claim(&db.pool, Uuid::new_v4()).await.unwrap().unwrap();
	assert!(new.token > old.token);
	assert!(
		operations::advance(&db.pool, &old, "transfer", &serde_json::json!({"chunks":"1"}))
			.await
			.is_err()
	);
	operations::advance(&db.pool, &new, "transfer", &serde_json::json!({"chunks":"1"}))
		.await
		.unwrap();
	let r = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT phase,progress FROM hydra.recovery_operation WHERE id=$1", &[&req.id])
		.await
		.unwrap();
	assert_eq!(r.get::<_, String>(0), "transfer");
}
#[tokio::test]
async fn p13_absence_threshold_is_inclusive_and_not_a_source_health_timer() {
	let db = Database::fresh(true).await;
	let c = db.pool.get().await.unwrap();
	for (offset, expected) in [(-1i64, false), (0, true), (1, true)] {
		let value:bool=c.query_one("SELECT hydra.peer_absence_expired('2026-11-01T00:00:00Z'::timestamptz,'2026-11-15T00:00:00Z'::timestamptz+($1::bigint*interval '1 millisecond'),1209600000)",&[&offset]).await.expect("one canonical peer absence predicate required").get(0);
		assert_eq!(value, expected);
	}
	assert!(
		!c.query_one("SELECT hydra.peer_absence_expired(NULL,clock_timestamp(),1209600000)", &[])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
}

#[tokio::test]
async fn p13_only_one_local_rejoin_decision_can_own_the_projection_transition() {
	let db = Database::fresh(true).await;
	let mut r = Enqueue {
		id: Uuid::new_v4(),
		local: db.context.site,
		remote: Some(db.secondary),
		kind: "rejoin_snapshot".into(),
		expected_generation: 1,
		decision_generation: 1,
		body: serde_json::json!({"reason":"first decision"}),
	};
	operations::enqueue(&db.pool, &r).await.unwrap();
	r.id = Uuid::new_v4();
	r.kind = "rejoin_journal".into();
	r.decision_generation = 2;
	assert!(
		operations::enqueue(&db.pool, &r).await.is_err(),
		"journal and snapshot cannot concurrently replace the same local effective state"
	);
}
