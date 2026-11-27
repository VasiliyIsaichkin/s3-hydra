use super::{control::control, data, support::Fixture, versioned};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t07_late_unversioned_put_blocks_a_successor_until_the_native_receipt() {
	late("put").await;
}
#[tokio::test]
async fn t07_late_unversioned_delete_blocks_a_successor_until_the_native_receipt() {
	late("delete").await;
}
#[tokio::test]
async fn t07_late_unversioned_complete_blocks_a_successor_until_the_native_receipt() {
	late("complete").await;
}

async fn late(kind: &str) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = data::source(&f, bucket, 0).await;
	data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t07-late-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"base".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let barrier = format!("late-{kind}");
	let mut fault = json!({"route":"A","fault":{"kind":"barrier","barrier":barrier,"method":match kind {"put"=>"PUT","delete"=>"DELETE",_=>"POST"},"path":format!("/{}/{key}",a.descriptor.bucket)}});
	if kind == "complete" {
		fault["fault"]["queryKey"] = json!("uploadId");
	}
	assert_eq!(control("fault", fault).await, 200);
	if kind == "delete" {
		sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	} else {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(&key)
			.body(vec![67; if kind == "complete" { 2 * 1048576 } else { 32 }].into())
			.send()
			.await
			.unwrap();
	}
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp() WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap();
	let rejected = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"must-not-publish".to_vec().into())
		.send()
		.await
		.err()
		.and_then(|e| e.code().map(str::to_owned));
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
	versioned::settled(&f, bucket).await;
	let raw = a.client.get_object().bucket(&a.descriptor.bucket).key(&key).send().await;
	let correct = if kind == "delete" {
		raw.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404))
	} else {
		raw.unwrap().body.collect().await.unwrap().into_bytes().as_ref() == vec![67; if kind == "complete" { 2 * 1048576 } else { 32 }]
	};
	sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	versioned::settled(&f, bucket).await;
	f.stop().await;
	assert_eq!(rejected.as_deref(), Some("OperationAborted"));
	assert!(
		correct,
		"a known late native effect must finish before another destructive mutation of the same Key is admitted"
	);
}

#[tokio::test]
async fn t07_late_aba_and_metadata_only_change_cannot_turn_readback_into_fencing() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, native) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t07-aba-{}", Uuid::new_v4());
	let base = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"base".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"lost-response-after-commit","method":"PUT","path":format!("/{}/{key}",native.descriptor.bucket)}})
		)
		.await,
		200
	);
	let unknown = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.if_match(base.e_tag().unwrap())
		.metadata("step", "unknown")
		.body(b"equal-A".to_vec().into())
		.send()
		.await
		.is_err();
	control("fault/clear", json!({"route":"A"})).await;
	let original = native
		.client
		.head_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.send()
		.await
		.unwrap()
		.e_tag
		.unwrap();
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.body(b"different-B".to_vec().into())
		.send()
		.await
		.unwrap();
	let again = native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.metadata("step", "unknown")
		.body(b"equal-A".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(
		again.e_tag(),
		Some(original.as_str()),
		"the control must really restore the same ETag after ABA"
	);
	data::restore_source_after_fault(&f, source).await;
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp() WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap();
	await_evidence(&f, bucket, &key, "readback_matches_pending").await;
	let changed = native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.metadata("step", "changed")
		.body(b"equal-A".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(changed.e_tag(), Some(original.as_str()));
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp() WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap();
	await_evidence(&f, bucket, &key, "pending_physical_outcome").await;
	let refused = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"blind-retry".to_vec().into())
		.send()
		.await
		.err()
		.and_then(|e| e.code().map(str::to_owned));
	let committed: i64 = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT count(*) FROM operation WHERE bucket_id=$1 AND result_revision_id IS NOT NULL",
			&[&bucket],
		)
		.await
		.unwrap()
		.get(0);
	native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	f.stop().await;
	assert!(unknown);
	assert_eq!(refused.as_deref(), Some("OperationAborted"));
	assert_eq!(committed, 1, "readback and equal ETags cannot acknowledge the unknown write");
}

async fn await_evidence(f: &Fixture, bucket: Uuid, key: &str, state: &str) {
	let result = tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			let seen: bool = f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.verification_state=$3)", &[&bucket,&key.as_bytes(),&state]).await.unwrap().get(0);
			if seen { break; }
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	}).await;
	if result.is_err() {
		let rows = f.state.pool.get().await.unwrap().query(
			"SELECT jsonb_build_object('operationState',o.state,'phase',m.request_phase,'verification',m.verification_state,'properties',m.expected_native_state->'properties','evidence',m.native_result) FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2 ORDER BY m.updated_at", &[&bucket, &key.as_bytes()]
		).await.unwrap();
		let evidence: Vec<serde_json::Value> = rows.iter().map(|r| r.get(0)).collect();
		panic!("missing resolver evidence {state}: {evidence:?}");
	}
}
