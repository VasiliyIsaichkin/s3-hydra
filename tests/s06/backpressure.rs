use super::{
	control,
	data::{lb_client, own_key, source},
	support::Fixture,
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_fanout_all_ready_sources_can_apply_bounded_backpressure() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (b_id, b) = source(&f, bucket, 1).await;
	for (id, native) in [(a_id, &a), (b_id, &b)] {
		let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), id, 0, 0).await.unwrap();
		let mut probe = s3_hydra::sources::probe::Probe {
			native,
			journal: &journal,
			evidence: Vec::new(),
		};
		let checked = probe.multipart("unused").await;
		let clean = probe.cleanup().await;
		checked.unwrap();
		clean.unwrap();
	}
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-backpressure-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"previous".to_vec().into())
		.send()
		.await
		.unwrap();
	let db = f.state.pool.get().await.unwrap();
	tokio::time::timeout(Duration::from_secs(8),async {loop {
		let n:i64=db.query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
		if n==2 {break;}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	for (route, native) in [("A", &a), ("B", &b)] {
		assert_eq!(
			control(
				"fault",
				json!({"route":route,"fault":{"kind":"delay","delayMs":5000,"method":"PUT","queryKey":"uploadId","path":format!("/{}/{key}",native.descriptor.bucket)}})
			)
			.await,
			200
		);
	}
	let started = tokio::time::Instant::now();
	let written = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(vec![17u8; 17 * 1048576].into())
		.send()
		.await;
	if written.is_ok() {
		assert!(
			started.elapsed() >= Duration::from_secs(5),
			"the delay must actually apply to the successful data path"
		);
	}
	for route in ["A", "B"] {
		assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
	}
	if written.is_ok() {
		tokio::time::timeout(Duration::from_secs(12),async {loop {
			let n:i64=db.query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
			if n==2 {break;}tokio::time::sleep(Duration::from_millis(20)).await;
		}}).await.unwrap();
		for native in [&a, &b] {
			let got = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
			assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), vec![17u8; 17 * 1048576]);
		}
	}
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	drop(db);
	f.stop().await;
	assert!(
		written.is_ok(),
		"when every queue is full, one viable source must backpressure the producer instead of detaching all branches"
	);
}
