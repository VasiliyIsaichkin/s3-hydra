use super::{
	control,
	data::{lb_client, own_key, source},
	support::Fixture,
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_retry_after_head_throttle_is_durable_and_not_retried_early() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (_, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-throttle-{}", Uuid::new_v4());
	super::tcp("edge-A", false).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"retry-after".to_vec().into())
		.send()
		.await
		.unwrap();
	let db = f.state.pool.get().await.unwrap();
	db.execute(
		"UPDATE repair_job SET state='blocked',blocked_reason='fixture_hold' WHERE destination_source_id=$1",
		&[&a_id],
	)
	.await
	.unwrap();
	tokio::time::timeout(Duration::from_secs(4),async {loop {
		let terminal:bool=db.query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3 AND m.request_phase='rejected')",&[&bucket,&key.as_bytes(),&a_id]).await.unwrap().get(0);
		if terminal {break;} tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	super::tcp("edge-A", true).await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":429,"retryAfter":"3","method":"HEAD","path":format!("/{}/{key}",a.descriptor.bucket)}})
		)
		.await,
		200
	);
	db.execute(
		"UPDATE repair_job SET state='ready',blocked_reason=NULL,next_attempt_at=clock_timestamp() WHERE destination_source_id=$1",
		&[&a_id],
	)
	.await
	.unwrap();
	let delayed = tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			let row = db
				.query_one(
					"SELECT state,extract(epoch FROM next_attempt_at-clock_timestamp())::double precision,attempt_count FROM repair_job WHERE destination_source_id=$1",
					&[&a_id],
				)
				.await
				.unwrap();
			if row.get::<_, String>(0) == "ready" && row.get::<_, f64>(1) > 2.5 {
				break row.get::<_, i64>(2);
			}
			if row.get::<_, String>(0) == "complete" {
				break -1;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.ok()
	.filter(|n| *n >= 0);
	if let Some(attempt) = delayed {
		tokio::time::timeout(Duration::from_millis(600), async {
			loop {
				let count: i64 = db
					.query_one("SELECT attempt_count FROM repair_job WHERE destination_source_id=$1", &[&a_id])
					.await
					.unwrap()
					.get(0);
				assert_eq!(count, attempt, "retry must not run before the provider delay");
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.unwrap_err();
		// This eventual-recovery budget also permits a real transport failure on
		// a pooled connection reopened after the TCP outage. The provider's 3s
		// lower bound and absence of early attempts are asserted above unchanged.
		tokio::time::timeout(Duration::from_secs(30), async {
			loop {
				let complete: bool = db
					.query_one("SELECT state='complete' FROM repair_job WHERE destination_source_id=$1", &[&a_id])
					.await
					.unwrap()
					.get(0);
				if complete {
					break;
				}
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.unwrap();
		let got = a.client.get_object().bucket(&a.descriptor.bucket).key(&key).send().await.unwrap();
		assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), b"retry-after");
	}
	for route in ["A", "B"] {
		assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
	}
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	drop(db);
	f.stop().await;
	assert!(
		delayed.is_some(),
		"provider Retry-After must be persisted instead of the shorter default backoff"
	);
}
