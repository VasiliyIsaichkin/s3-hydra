use super::{
	control::{control, control_json},
	data,
	support::Fixture,
	versioned,
};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn t09_upstream_throttle_changes_dispatch_across_instances_without_parallel_reads() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-throttle-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"throttled-photo".to_vec().into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(15), async {
		loop {
			let n:i64 = f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'", &[&bucket,&key.as_bytes()]).await.unwrap().get(0);
			if n == 2 { break; }
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	}).await.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":503,"retryAfter":"30","method":"GET","path":format!("/{}/{key}",sources[0].1.descriptor.bucket)}})
		)
		.await,
		200
	);
	let first = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	assert_eq!(first.body.collect().await.unwrap().into_bytes().as_ref(), b"throttled-photo");
	let before = control_json("stats", json!({"route":"A"})).await;
	for _ in 0..6 {
		let read = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
		assert_eq!(read.body.collect().await.unwrap().into_bytes().as_ref(), b"throttled-photo");
	}
	let after = control_json("stats", json!({"route":"A"})).await;
	let delta = after["operations"]["get"].as_u64().unwrap() - before["operations"]["get"].as_u64().unwrap();
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
	assert_eq!(
		delta, 0,
		"Retry-After must suppress new native dispatch on both Hydra instances, not merely log SlowDown"
	);
}
