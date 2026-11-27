use super::support::Database;
use s3_hydra::state::{
	auxiliary_receipts::{self as receipts, Key},
	projection::Candidate,
};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn p13_auxiliary_native_intents_and_receipts_are_not_replaceable_projection_rows() {
	let db = Database::fresh(true).await;
	let c = db.pool.get().await.unwrap();
	let global: bool = c
		.query_one(
			"SELECT to_regclass('hydra.native_aux_attempt') IS NOT NULL AND to_regclass('hydra.native_aux_receipt') IS NOT NULL",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	assert!(
		global,
		"Create/Part/Abort/policy dispatch and raw results need global durable storage before projection finalize"
	);
}

#[tokio::test]
async fn p13_auxiliary_receipts_keep_immutable_scope_and_result_across_cutover() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let generation = receipts::guard(&tx, Some(1)).await.unwrap();
	let keys = ["create", "part", "abort", "policy"].map(|kind| Key {
		kind,
		subject: Uuid::new_v4(),
		source: Uuid::new_v4(),
		ordinal: 0,
	});
	for key in keys {
		receipts::prepare(&tx, key, generation, &json!({"nativeUpload":"owned-native-id","config":1,"credential":1}))
			.await
			.unwrap();
	}
	tx.commit().await.unwrap();
	drop(c);
	let candidate = Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&db.pool).await.unwrap();
	candidate.activate(&db.pool).await.unwrap();
	for key in keys {
		let value = json!({"phase":"synthetic-unit-result"});
		receipts::record(&db.pool, key, &value).await.unwrap();
		receipts::record(&db.pool, key, &value).await.unwrap();
		assert!(receipts::record(&db.pool, key, &json!({"phase":"changed"})).await.is_err());
	}
	let mut c = db.pool.get().await.unwrap();
	let count: i64 = c
		.query_one(
			"SELECT count(*) FROM hydra.native_aux_attempt a JOIN hydra.native_aux_receipt r USING(kind,subject_id,source_id,ordinal) WHERE a.generation=1",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(count, 4, "one immutable raw result per dispatch, retained globally after G1→G2");
	let tx = c.transaction().await.unwrap();
	assert!(receipts::guard(&tx, Some(1)).await.is_err());
	tx.rollback().await.unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let generation = receipts::guard(&tx, Some(2)).await.unwrap();
	assert!(receipts::prepare(&tx, keys[0], generation, &json!({"nativeUpload":"wrong"})).await.is_err());
}
