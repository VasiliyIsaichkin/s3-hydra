use super::{
	control,
	data::{lb_client, own_key, source},
	support::Fixture,
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_fanout_starts_both_sources_and_ack_does_not_wait_for_second() {
	exercise(65536).await;
}

#[tokio::test]
async fn t06_fanout_large_starts_both_sources_and_ack_does_not_wait_for_second() {
	exercise(9 * 1024 * 1024).await;
}

#[tokio::test]
async fn t06_fanout_waits_for_first_ready_source_before_streaming() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = source(&f, bucket, 0).await;
	let (_, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-start-{}", Uuid::new_v4());
	let bytes = vec![61u8; 9 * 1024 * 1024];
	for (route, native) in [("A", &a), ("B", &b)] {
		assert_eq!(control("fault", json!({"route":route,"fault":{"kind":"barrier","barrier":format!("{route}-{key}"),"method":"POST","queryKey":"uploads","path":format!("/{}/{key}",native.descriptor.bucket)}})).await,200);
	}
	let object = key.clone();
	let mut writing = tokio::spawn(async move { sdk.put_object().bucket(bucket.to_string()).key(object).body(bytes.into()).send().await });
	for route in ["A", "B"] {
		assert_eq!(control("barrier/wait", json!({"route":route,"barrier":format!("{route}-{key}")})).await, 200);
	}
	let early = tokio::time::timeout(Duration::from_millis(300), &mut writing).await;
	let waited = early.is_err();
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":format!("A-{key}")})).await, 200);
	let acknowledged = if waited {
		tokio::time::timeout(Duration::from_secs(5), &mut writing)
			.await
			.is_ok_and(|r| r.is_ok_and(|r| r.is_ok()))
	} else {
		false
	};
	for route in ["A", "B"] {
		assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
	}
	if !writing.is_finished() {
		let _ = writing.await;
	}
	if acknowledged {
		let got = a.client.get_object().bucket(&a.descriptor.bucket).key(&key).send().await.unwrap();
		assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), vec![61u8; 9 * 1024 * 1024]);
	}
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
	assert!(
		waited && acknowledged,
		"opening both native MPU must not consume slow-body queue grace before any source is ready"
	);
}

async fn exercise(size: usize) {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, a) = source(&fixture, bucket, 0).await;
	let (_, b) = source(&fixture, bucket, 1).await;
	let keys = own_key(&fixture, bucket, "read_write").await;
	let sdk = lb_client(&fixture, &keys, bucket);
	let key = format!("t06-{}", Uuid::new_v4());
	let bytes: Vec<u8> = (0..size).map(|index| (index.wrapping_mul(31) ^ (index >> 7) ^ 606) as u8).collect();
	for (route, native) in [("A", &a), ("B", &b)] {
		let mut fault = json!({"kind":"barrier","barrier":format!("{route}-{key}"),"method":if size>1048576{"POST"}else{"PUT"},"path":format!("/{}/{key}",native.descriptor.bucket)});
		if size > 1048576 {
			fault["queryKey"] = json!("uploadId");
		}
		assert_eq!(control("fault", json!({"route":route,"fault":fault})).await, 200);
	}
	let retry_client = sdk.clone();
	let target = key.clone();
	let payload = bytes.clone();
	let mut writing = tokio::spawn(async move { sdk.put_object().bucket(bucket.to_string()).key(target).body(payload.into()).send().await });
	let (a_started, b_started) = tokio::join!(
		control("barrier/wait", json!({"route":"A","barrier":format!("A-{key}")})),
		control("barrier/wait", json!({"route":"B","barrier":format!("B-{key}")}))
	);
	if a_started == 200 {
		assert_eq!(control("barrier/release", json!({"route":"A","barrier":format!("A-{key}")})).await, 200);
	}
	let outcome = tokio::time::timeout(Duration::from_secs(2), &mut writing).await;
	let finished = outcome.is_ok();
	let acknowledged = outcome.is_ok_and(|result| result.is_ok_and(|native| native.is_ok()));
	let mut extra = None;
	if acknowledged && b_started == 200 {
		use aws_sdk_s3::error::ProvideErrorMetadata;
		let retry = retry_client
			.put_object()
			.bucket(bucket.to_string())
			.key(&key)
			.body(b"must-not-overwrite".to_vec().into())
			.send()
			.await;
		assert_eq!(
			retry.unwrap_err().as_service_error().and_then(|e| e.code()),
			Some("OperationAborted"),
			"pending native B must fence the same Key after A ACK"
		);
		let jobs:i64=fixture.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM repair_job j JOIN object_head h ON h.head_revision_id=j.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND j.state IN ('ready','leased')", &[&bucket,&key.as_bytes()]).await.unwrap().get(0);
		assert_eq!(jobs, 1, "missing B repair is durable before ACK");
		let independent = format!("{key}-other");
		retry_client
			.put_object()
			.bucket(bucket.to_string())
			.key(&independent)
			.body(b"independent".to_vec().into())
			.send()
			.await
			.unwrap();
		extra = Some(independent);
	}
	for route in ["A", "B"] {
		assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
	}
	if !finished {
		let _ = writing.await;
	}
	let both = [a_started, b_started] == [200, 200];
	if both && acknowledged {
		for object in std::iter::once(&key).chain(extra.iter()) {
			tokio::time::timeout(Duration::from_secs(8),async {
            loop {
                let copies:i64=fixture.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'", &[&bucket,&object.as_bytes()]).await.unwrap().get(0);
                if copies==2 {break;}
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.expect("both native receipts must converge after releasing B");
		}
		let events: i64 = fixture
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				r#"SELECT count(*) FROM outbox_event e JOIN mutation_attempt m ON m.id=e.producer_id
			 JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2
			 AND e.event_type='ReplicaStateChanged' AND m.request_phase='completed' AND m.verification_state='verified'
			 AND convert_from(e.payload,'UTF8')::jsonb->>'operationId'=o.id::text
			 AND convert_from(e.payload,'UTF8')::jsonb->>'revisionId'=o.result_revision_id::text
			 AND convert_from(e.payload,'UTF8')::jsonb->>'sourceId'=m.source_id::text"#,
				&[&bucket, &key.as_bytes()],
			)
			.await
			.unwrap()
			.get(0);
		assert!(events > 0, "late replica status must have a durable reactive event");
		for native in [&a, &b] {
			let object = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
			assert_eq!(object.body.collect().await.unwrap().into_bytes().as_ref(), bytes);
		}
	}
	for native in [&a, &b] {
		if let Some(object) = &extra {
			native
				.client
				.delete_object()
				.bucket(&native.descriptor.bucket)
				.key(object)
				.send()
				.await
				.unwrap();
		}
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	assert_eq!([a_started, b_started], [200, 200], "both sources must start before either can finish");
	assert!(acknowledged, "first complete copy and PG commit must ACK while B is still held");
	fixture.stop().await;
}
