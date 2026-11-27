use super::{
	control,
	data::{lb_client, own_key, source},
	support::Fixture,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_delete_acks_with_one_source_and_replays_tombstone_after_restart() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = source(&f, bucket, 0).await;
	let (b_id, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"must-not-resurrect".to_vec().into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(8),async{loop{
        let n:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
        if n==2{break;}tokio::time::sleep(Duration::from_millis(20)).await;
    }}).await.unwrap();
	super::tcp("edge-B", false).await;
	let deleted = sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await;
	let hidden = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.err()
		.is_some_and(|e| e.code() == Some("NoSuchKey"));
	let refusal=tokio::time::timeout(Duration::from_secs(4),async{loop{
        let saved:bool=f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND o.kind='delete' AND m.source_id=$3 AND m.request_phase='rejected')",&[&bucket,&key.as_bytes(),&b_id]).await.unwrap().get(0);
        if saved{break;}tokio::time::sleep(Duration::from_millis(20)).await;
    }}).await;
	// This case kills after a confirmed pre-connect failure. Do not accidentally
	// kill a new background Delete already in flight; that is an unknown-outcome
	// scenario and must remain quarantined instead of being retried blindly.
	let held=tokio::time::timeout(Duration::from_secs(8),async {loop {
		let db=f.state.pool.get().await.unwrap();
		db.execute("UPDATE repair_job SET state='blocked',blocked_reason='fixture_hold' WHERE destination_source_id=$1 AND kind='delete' AND state='ready'",&[&b_id]).await.unwrap();
		let quiet:bool=db.query_one("SELECT EXISTS(SELECT 1 FROM repair_job WHERE destination_source_id=$1 AND kind='delete' AND state='blocked' AND blocked_reason='fixture_hold') AND NOT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$2 AND o.key_bytes=$3 AND o.kind='delete' AND m.request_phase IN ('publish_armed','publish_dispatched','native_completed'))",&[&b_id,&bucket,&key.as_bytes()]).await.unwrap().get(0);
		if quiet {break;}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await;
	for index in [0, 1] {
		assert_eq!(control("restart", json!({"index":index,"hard":true})).await, 200);
	}
	super::tcp("edge-B", true).await;
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE repair_job SET state='ready',blocked_reason=NULL,next_attempt_at=clock_timestamp() WHERE destination_source_id=$1 AND blocked_reason='fixture_hold'",
			&[&b_id],
		)
		.await
		.unwrap();
	let cleared = tokio::time::timeout(Duration::from_secs(15), async {
		loop {
			let mut missing = true;
			for native in [&a, &b] {
				missing &= native
					.client
					.head_object()
					.bucket(&native.descriptor.bucket)
					.key(&key)
					.send()
					.await
					.err()
					.is_some_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404));
			}
			if missing {
				break;
			}
			tokio::time::sleep(Duration::from_millis(25)).await;
		}
	})
	.await;
	if deleted.is_err() || !hidden || refusal.is_err() || cleared.is_err() {
		let rows=f.state.pool.get().await.unwrap().query("SELECT o.state,m.request_phase,m.verification_state,m.native_result->>'error' FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND o.kind='delete'",&[&bucket,&key.as_bytes()]).await.unwrap();
		eprintln!(
			"delete_outcome: code={:?}, hidden={hidden}, refusal={}, cleared={}, attempts={:?}",
			deleted.as_ref().err().and_then(|e| e.code()),
			refusal.is_ok(),
			cleared.is_ok(),
			rows.iter()
				.map(|r| (
					r.get::<_, String>(0),
					r.get::<_, String>(1),
					r.get::<_, String>(2),
					r.get::<_, Option<String>>(3)
				))
				.collect::<Vec<_>>()
		);
	}
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
	assert!(
		deleted.is_ok() && hidden && refusal.is_ok() && held.is_ok() && cleared.is_ok(),
		"one completed delete plus durable PG tombstone must ACK and later remove the unavailable replica: code={:?}, hidden={hidden}, refusal={}, cleared={}",
		deleted.as_ref().err().and_then(|e| e.code()),
		refusal.is_ok(),
		cleared.is_ok()
	);
}
