use super::{
	data::{lb_client, own_key, source},
	support::Fixture,
};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_unavailable_all_sources_or_pg_never_produces_successful_ack() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = source(&f, bucket, 0).await;
	let (_, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let mut objects = Vec::new();
	for size in [64, 9 * 1048576] {
		let key = format!("t06-unavailable-{}", Uuid::new_v4());
		for route in ["edge-A", "edge-B"] {
			super::tcp(route, false).await;
		}
		let result = tokio::time::timeout(
			Duration::from_secs(10),
			sdk.put_object().bucket(bucket.to_string()).key(&key).body(vec![17u8; size].into()).send(),
		)
		.await;
		for route in ["edge-A", "edge-B"] {
			super::tcp(route, true).await;
		}
		assert!(
			result.is_ok_and(|r| r.is_err()),
			"both sources down must produce a bounded error for size={size}"
		);
		objects.push(key);
	}
	let key = format!("t06-no-pg-{}", Uuid::new_v4());
	super::tcp("PG", false).await;
	let result = tokio::time::timeout(
		Duration::from_secs(12),
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(&key)
			.body(b"no-pg-no-ack".to_vec().into())
			.send(),
	)
	.await;
	super::tcp("PG", true).await;
	assert!(result.is_ok_and(|r| r.is_err()), "no local PG must produce a bounded error");
	objects.push(key);
	let db = f.state.pool.get().await.unwrap();
	for key in objects {
		let exists: bool = db
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM object_head WHERE bucket_id=$1 AND key_bytes=$2)",
				&[&bucket, &key.as_bytes()],
			)
			.await
			.unwrap()
			.get(0);
		assert!(!exists, "no success may be fabricated from failed I/O");
		for native in [&a, &b] {
			let head = native
				.client
				.head_object()
				.bucket(&native.descriptor.bucket)
				.key(&key)
				.send()
				.await
				.unwrap_err();
			assert_eq!(head.raw_response().map(|r| r.status().as_u16()), Some(404));
		}
	}
	drop(db);
	f.stop().await;
}
