use super::{
	control::{control, control_json},
	data,
	support::Fixture,
	versioned,
};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t09_throttle_recovery_is_site_paced_and_does_not_reset_after_one_success() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-recover-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"recovery".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let path = format!("/{}/{key}", sources[0].1.descriptor.bucket);
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":429,"retryAfter":"30","method":"GET","path":path}})
		)
		.await,
		200
	);
	sdk.get_object()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.body
		.collect()
		.await
		.unwrap();
	let admin = f.login().await;
	let status = f.call("GET", &format!("/sources/{}", sources[0].0), Value::Null, &admin, None, None).await;
	assert_eq!(status.body["backpressure"]["mode"], "limited");
	assert!(status.body["backpressure"]["retryNotBefore"].is_string());
	assert_eq!(status.body["backpressure"]["lastHttpStatus"], 429);
	assert!(status.body.get("credentialId").is_none());
	// Deterministic clock control in the owned fixture, never a product bypass.
	f.owner
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE source_backpressure SET epoch=epoch+1,retry_at=clock_timestamp(),next_dispatch_at=clock_timestamp(),spacing_ms=5000 WHERE source_id=$1",
			&[&sources[0].0],
		)
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"response-barrier","barrier":"t09-rate-probe","method":"GET","path":path}})
		)
		.await,
		200
	);
	let client = sdk.clone();
	let name = key.clone();
	let reading = tokio::spawn(async move {
		client
			.get_object()
			.bucket(bucket.to_string())
			.key(name)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
	});
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"t09-rate-probe"})).await, 200);
	let before = control_json("stats", json!({"route":"A"})).await;
	let fallback = tokio::time::timeout(Duration::from_secs(2), sdk.get_object().bucket(bucket.to_string()).key(&key).send())
		.await
		.unwrap()
		.unwrap();
	assert_eq!(fallback.body.collect().await.unwrap().into_bytes().as_ref(), b"recovery");
	let after = control_json("stats", json!({"route":"A"})).await;
	assert_eq!(
		before["operations"]["get"], after["operations"]["get"],
		"another instance cannot dispatch into the held recovery interval"
	);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"t09-rate-probe"})).await, 200);
	assert_eq!(reading.await.unwrap().as_ref(), b"recovery");
	let row = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT strikes,successes,spacing_ms FROM source_backpressure WHERE source_id=$1",
			&[&sources[0].0],
		)
		.await
		.unwrap();
	assert!(row.get::<_, i32>(0) > 0);
	assert_eq!(row.get::<_, i32>(1), 1, "one success must not release the backlog");
	assert_eq!(row.get::<_, i32>(2), 2500);
	for _ in 1..16 {
		f.owner
			.get()
			.await
			.unwrap()
			.execute(
				"UPDATE source_backpressure SET epoch=epoch+1,retry_at=clock_timestamp(),next_dispatch_at=clock_timestamp() WHERE source_id=$1",
				&[&sources[0].0],
			)
			.await
			.unwrap();
		sdk.get_object()
			.bucket(bucket.to_string())
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap();
	}
	let row = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT strikes,successes,spacing_ms FROM source_backpressure WHERE source_id=$1",
			&[&sources[0].0],
		)
		.await
		.unwrap();
	assert_eq!((row.get::<_, i32>(0), row.get::<_, i32>(1), row.get::<_, i32>(2)), (0, 16, 0));
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_all_sources_limited_returns_retry_hint_without_stale_bytes_or_more_native_io() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-both-limited-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"both-limited".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	for (i, route) in ["A", "B"].iter().enumerate() {
		assert_eq!(
			control(
				"fault",
				json!({"route":route,"fault":{"kind":"status","status":429,"retryAfter":"30","method":"GET","path":format!("/{}/{key}",sources[i].1.descriptor.bucket)}})
			)
			.await,
			200
		);
	}
	let error = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap_err();
	assert_eq!(error.raw_response().unwrap().status().as_u16(), 503);
	assert_eq!(error.raw_response().unwrap().headers().get("retry-after"), Some("1"));
	let a = control_json("stats", json!({"route":"A"})).await;
	let b = control_json("stats", json!({"route":"B"})).await;
	assert!(sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.is_err());
	assert_eq!(a["operations"]["get"], control_json("stats", json!({"route":"A"})).await["operations"]["get"]);
	assert_eq!(b["operations"]["get"], control_json("stats", json!({"route":"B"})).await["operations"]["get"]);
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_limited_source_keeps_first_copy_ack_and_durable_repair_without_waiting_for_retry_after() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let seed = format!("t09-throttle-seed-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&seed)
		.body(b"seed".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"status","status":503,"retryAfter":"30","method":"GET","path":format!("/{}/{seed}",sources[1].1.descriptor.bucket)}})
		)
		.await,
		200
	);
	// Put A on a failed read once so the sequential fallback reaches B.
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":403,"method":"GET","path":format!("/{}/{seed}",sources[0].1.descriptor.bucket)}})
		)
		.await,
		200
	);
	assert!(sdk.get_object().bucket(bucket.to_string()).key(&seed).send().await.is_err());
	let key = format!("t09-deferred-{}", Uuid::new_v4());
	let put = tokio::time::timeout(
		Duration::from_secs(5),
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(&key)
			.body(b"durable-first-copy".to_vec().into())
			.send(),
	)
	.await
	.unwrap()
	.unwrap();
	assert!(put.e_tag().is_some());
	assert_eq!(
		sources[0]
			.1
			.client
			.get_object()
			.bucket(&sources[0].1.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
			.as_ref(),
		b"durable-first-copy"
	);
	let pending:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND r.key_bytes=$2 AND j.destination_source_id=$3 AND j.state<>'complete'",&[&bucket,&key.as_bytes(),&sources[1].0]).await.unwrap().get(0);
	assert_eq!(pending, 1, "successful first-copy ACK must retain the delayed target obligation");
	f.owner
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE source_backpressure SET epoch=epoch+1,retry_at=clock_timestamp(),next_dispatch_at=clock_timestamp(),spacing_ms=4000 WHERE source_id=$1",
			&[&sources[1].0],
		)
		.await
		.unwrap();
	versioned::settled_within(&f, bucket, Duration::from_secs(45)).await;
	assert_eq!(
		sources[1]
			.1
			.client
			.get_object()
			.bucket(&sources[1].1.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
			.as_ref(),
		b"durable-first-copy"
	);
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}
