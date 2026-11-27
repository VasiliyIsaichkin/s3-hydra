use super::{control::control, data, support::Fixture};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn t08_complete_known_rejection_releases_the_session_for_abort() {
	Box::pin(rejected()).await;
}

async fn rejected() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, source) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-rejected-complete-{}", Uuid::new_v4());
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let part = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(vec![3; 1048576].into())
		.send()
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":403,"method":"POST","path":format!("/{}/{key}",source.descriptor.bucket),"queryKey":"uploadId"}})
		)
		.await,
		200
	);
	let failed = sdk
		.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.multipart_upload(
			CompletedMultipartUpload::builder()
				.parts(CompletedPart::builder().part_number(1).e_tag(part.e_tag().unwrap()).build())
				.build(),
		)
		.send()
		.await;
	let id = Uuid::parse_str(&upload).unwrap();
	let released = tokio::time::timeout(std::time::Duration::from_secs(3), async {
		loop {
			let ready: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT state IN ('open','paused') FROM multipart_upload WHERE logical_upload_id=$1", &[&id])
				.await
				.unwrap()
				.get(0);
			if ready {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	let aborted = sdk.abort_multipart_upload().bucket(bucket.to_string()).key(&key).upload_id(upload).send().await;
	f.stop().await;
	assert_eq!(failed.unwrap_err().code(), Some("AccessDenied"));
	assert!(
		released && aborted.is_ok(),
		"known terminal rejection has no physical publication left to fence"
	);
}

#[tokio::test]
async fn t08_complete_native_receipt_recovers_after_both_processes_die_before_verification() {
	Box::pin(receipt_recovery()).await;
}

async fn receipt_recovery() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, source) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-receipt-recovery-{}", Uuid::new_v4());
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let expected = vec![5; 1048576];
	let part = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(expected.clone().into())
		.send()
		.await
		.unwrap();
	let manifest = CompletedMultipartUpload::builder()
		.parts(CompletedPart::builder().part_number(1).e_tag(part.e_tag().unwrap()).build())
		.build();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"barrier","barrier":"complete-verify","method":"GET","path":format!("/{}/{key}",source.descriptor.bucket),"queryKey":"x-id","queryValue":"GetObject"}})
		)
		.await,
		200
	);
	let client = sdk.clone();
	let target = key.clone();
	let logical = upload.clone();
	let parts = manifest.clone();
	let request = tokio::spawn(async move {
		client
			.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(target)
			.upload_id(logical)
			.multipart_upload(parts)
			.send()
			.await
	});
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"complete-verify"})).await, 200);
	let raw_head = source.client.head_object().bucket(&source.descriptor.bucket).key(&key).send().await.unwrap();
	assert_eq!(raw_head.content_type(), Some("binary/octet-stream"));
	let id = Uuid::parse_str(&upload).unwrap();
	let durable:bool=f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN multipart_upload u ON u.completion_operation_id=m.operation_id WHERE u.logical_upload_id=$1 AND m.native_result ? 'multipartTransport' AND m.request_phase='publish_dispatched')",&[&id]).await.unwrap().get(0);
	for index in [0, 1] {
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	}
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"complete-verify"})).await, 200);
	f.state.pool.get().await.unwrap().execute("UPDATE object_lease l SET expires_at=clock_timestamp()-interval '1 second' FROM multipart_upload u WHERE u.logical_upload_id=$1 AND u.completion_operation_id=l.operation_id",&[&id]).await.unwrap();
	for index in [0, 1] {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	let _ = tokio::time::timeout(std::time::Duration::from_secs(1), request).await;
	// An abruptly killed verifier keeps its 15s durable claim until expiry.
	let recovered = tokio::time::timeout(std::time::Duration::from_secs(20), async {
		loop {
			let done: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT state='completed' AND result_revision_id IS NOT NULL FROM multipart_upload WHERE logical_upload_id=$1",
					&[&id],
				)
				.await
				.unwrap()
				.get(0);
			if done {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	if recovered {
		sdk.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.multipart_upload(manifest)
			.send()
			.await
			.unwrap();
		let body = sdk
			.get_object()
			.bucket(bucket.to_string())
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes();
		assert_eq!(body.as_ref(), expected);
		sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	}
	f.stop().await;
	assert!(durable && recovered, "a known transport receipt survives process loss; no blind Complete retry");
}
