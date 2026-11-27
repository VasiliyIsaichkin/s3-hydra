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
async fn t06_read_slow_headers_fail_over_before_the_global_budget_expires() {
	slow_headers(false).await;
}

#[tokio::test]
async fn t06_read_head_slow_headers_fail_over_before_the_global_budget_expires() {
	slow_headers(true).await;
}

async fn slow_headers(head: bool) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = source(&f, bucket, 0).await;
	let (_, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-headers-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"fallback-before-timeout".to_vec().into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(5),async {loop {
		let count:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
		if count==2 {break;} tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"delay","delayMs":10000,"method":if head{"HEAD"}else{"GET"},"path":format!("/{}/{key}",a.descriptor.bucket)}})
		)
		.await,
		200
	);
	let got = tokio::time::timeout(Duration::from_secs(8), async {
		if head {
			let result = sdk.head_object().bucket(bucket.to_string()).key(&key).send().await.ok()?;
			return (result.content_length() == Some(b"fallback-before-timeout".len() as i64)).then(|| bytes::Bytes::from_static(b"fallback-before-timeout"));
		}
		let result = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.ok()?;
		result.body.collect().await.ok().map(|v| v.into_bytes())
	})
	.await
	.ok()
	.flatten();
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
	assert_eq!(
		got.as_deref(),
		Some(b"fallback-before-timeout".as_slice()),
		"one source must not consume the entire header failover deadline"
	);
}

#[tokio::test]
async fn t06_read_fallback_and_midstream_resume_preserve_exact_offsets() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (b_id, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-{}", Uuid::new_v4());
	let bytes: Vec<u8> = (0..3 * 1048576).map(|i| ((i * 31) ^ (i >> 7) ^ 606) as u8).collect();
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(bytes.clone().into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(8),async{loop{
        let copies:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
        if copies==2{break;}tokio::time::sleep(Duration::from_millis(20)).await;
    }}).await.unwrap();
	for status in [404, 403, 503] {
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"status","status":status,"method":"GET","path":format!("/{}/{key}",a.descriptor.bucket)}})
			)
			.await,
			200
		);
		let got = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
		assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), bytes);
	}
	// The 503 scenario established its own cooldown. Advance that independent
	// fixture clock before the following body-reset scenarios; otherwise a healthy
	// fallback intentionally leaves the next one-shot A fault unconsumed.
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE source_backpressure SET epoch=epoch+1,strikes=0,retry_at=clock_timestamp(),next_dispatch_at=clock_timestamp() WHERE source_id=$1",
			&[&a_id],
		)
		.await
		.unwrap();
	let mut failures = Vec::new();
	for range in [None, Some("bytes=70001-2100071"), Some("bytes=-1400000")] {
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"reset-body","afterBytes":131071,"method":"GET","path":format!("/{}/{key}",a.descriptor.bucket)}})
			)
			.await,
			200
		);
		let got = sdk
			.get_object()
			.bucket(bucket.to_string())
			.key(&key)
			.set_range(range.map(str::to_owned))
			.send()
			.await;
		let actual = match got {
			Ok(v) => v.body.collect().await.ok().map(|v| v.into_bytes()),
			Err(_) => None,
		};
		let expected = match range {
			None => bytes.as_slice(),
			Some("bytes=-1400000") => &bytes[bytes.len() - 1400000..],
			_ => &bytes[70001..=2100071],
		};
		failures.push(actual.as_ref().is_none_or(|v| v.as_ref() != expected));
	}
	for (label, override_b) in [
		("status", json!({"kind":"response-override","responseStatus":200})),
		("etag", json!({"kind":"response-override","responseHeaders":{"etag":"\"wrong-revision\""}})),
		("length", json!({"kind":"response-override","responseHeaders":{"content-length":"1"}})),
		("range", json!({"kind":"response-override","responseHeaders":{"content-range":"bytes 0-1/2"}})),
		("corrupt", json!({"kind":"corrupt-response"})),
	] {
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"reset-body","afterBytes":131071,"method":"GET","path":format!("/{}/{key}",a.descriptor.bucket)}})
			)
			.await,
			200
		);
		let mut fault = override_b;
		fault["method"] = json!("GET");
		fault["path"] = json!(format!("/{}/{key}", b.descriptor.bucket));
		assert_eq!(control("fault", json!({"route":"B","fault":fault})).await, 200);

		let got = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
		let mut body = got.body;
		let mut prefix = Vec::new();
		let mut failed = false;
		while let Some(part) = body.next().await {
			match part {
				Ok(part) => prefix.extend_from_slice(&part),
				Err(_) => {
					failed = true;
					break;
				}
			}
		}
		assert!(
			failed && prefix.len() < bytes.len(),
			"invalid replacement {label}: error={failed}, delivered={}, total={}, first_mismatch={:?}",
			prefix.len(),
			bytes.len(),
			prefix.iter().zip(&bytes).position(|(a, b)| a != b)
		);
		if label != "corrupt" {
			assert_eq!(prefix.as_slice(), &bytes[..prefix.len()], "no XML or wrong revision in the partial response");
		}
	}
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE replica_state SET state='stale' WHERE source_id=$1", &[&b_id])
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":503,"method":"GET","path":format!("/{}/{key}",a.descriptor.bucket)}})
		)
		.await,
		200
	);
	let missing = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap_err();
	assert_eq!(
		missing.code(),
		Some("ServiceUnavailable"),
		"known live object with no valid copy is 503; stale B is not a candidate"
	);

	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
	assert!(
		!failures.into_iter().any(|v| v),
		"midstream reset must resume the pinned revision with exact full/ranged bytes"
	);
	let _ = (a_id, b_id);
}
