use super::{control::control, data, reconcile, support::Fixture};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn t09_one_failed_candidate_does_not_hold_the_completed_walk_or_other_keys() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, native) = data::source(&f, bucket, 0).await;
	reconcile(&f, bucket, source).await;
	let bad = format!("t09-candidate-a-{}", Uuid::new_v4());
	let good = format!("t09-candidate-b-{}", Uuid::new_v4());
	for key in [&bad, &good] {
		native
			.client
			.put_object()
			.bucket(&native.descriptor.bucket)
			.key(key)
			.body(b"external-candidate".to_vec().into())
			.send()
			.await
			.unwrap();
	}
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":403,
		"method":"GET","path":format!("/{}/{bad}",native.descriptor.bucket)}})
		)
		.await,
		200
	);
	let status = reconcile(&f, bucket, source).await;
	assert_eq!(status["observer"]["phase"], "idle", "LIST completion is independent of one failed confirmation");
	let db = f.state.pool.get().await.unwrap();
	let count: i64 = db
		.query_one(
			"SELECT count(*) FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &good.as_bytes()],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(count, 1, "the next key must still be accepted");
	let pending: i64 = db
		.query_one(
			"SELECT count(*) FROM observed_object WHERE source_id=$1 AND key_bytes=$2 AND candidate_state='pending'",
			&[&source, &bad.as_bytes()],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(pending, 1, "a permission error is not deletion or unsupported");
	drop(db);
	for key in [&bad, &good] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
	}
	f.stop().await;
}
