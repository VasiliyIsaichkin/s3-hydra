use super::{
	data::{lb_client, own_key, source},
	support::Fixture,
};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_conditions_degraded_if_match_uses_the_current_replica() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (_, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-{}", Uuid::new_v4());
	super::tcp("edge-A", false).await;
	let first = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"first".to_vec().into())
		.send()
		.await
		.unwrap();
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE repair_job SET state='blocked',blocked_reason='fixture_hold' WHERE destination_source_id=$1",
			&[&a_id],
		)
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(6), async { loop {
		let clear:bool = f.state.pool.get().await.unwrap().query_one("SELECT NOT EXISTS(SELECT 1 FROM object_lease l WHERE l.bucket_id=$1 AND l.key_bytes=$2 AND l.expires_at>clock_timestamp()) AND EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3 AND m.request_phase='rejected')", &[&bucket, &key.as_bytes(), &a_id]).await.unwrap().get(0);
		if clear { break; }
		tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();

	let updated = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.if_match(first.e_tag().unwrap())
		.body(b"second".to_vec().into())
		.send()
		.await;
	super::tcp("edge-A", true).await;
	let mut exact = false;
	if updated.is_ok() {
		let ready = tokio::time::timeout(Duration::from_secs(12), async { loop {
			let n:i64 = f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'", &[&bucket, &key.as_bytes()]).await.unwrap().get(0);
			if n == 2 { break; }
			tokio::time::sleep(Duration::from_millis(20)).await;
		}}).await;
		exact = ready.is_ok();
		for native in [&a, &b] {
			let get = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
			exact &= get.body.collect().await.unwrap().into_bytes().as_ref() == b"second";
		}
	}
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;

	assert!(
		updated.is_ok() && exact,
		"If-Match must use B's known current mapping while A is missing, then repair the new revision"
	);
}
