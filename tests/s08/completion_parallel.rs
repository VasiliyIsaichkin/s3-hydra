use super::{control::control, data, support::Fixture};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t08_complete_fast_anchor_does_not_wait_for_optional_listparts() {
	Box::pin(fast_anchor()).await;
}

async fn fast_anchor() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let _ = data::source(&f, bucket, 0).await;
	let (_, b) = data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-fast-anchor-{}", Uuid::new_v4());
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
	let id = Uuid::parse_str(&upload).unwrap();
	tokio::time::timeout(Duration::from_secs(5), async { loop {
		let done: bool = f.state.pool.get().await.unwrap().query_one("SELECT NOT EXISTS(SELECT 1 FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=$1 AND n.state IN ('prepared','dispatched'))", &[&id]).await.unwrap().get(0);
		if done { break; } tokio::time::sleep(Duration::from_millis(10)).await;
	}}).await.unwrap();
	assert_eq!(control("fault", json!({"route":"B","fault":{"kind":"barrier","barrier":"optional-preflight","method":"GET","path":format!("/{}/{key}",b.descriptor.bucket),"queryKey":"uploadId"}})).await, 200);
	let client = sdk.clone();
	let target = key.clone();
	let logical = upload.clone();
	let manifest = CompletedMultipartUpload::builder()
		.parts(CompletedPart::builder().part_number(1).e_tag(part.e_tag().unwrap()).build())
		.build();
	let request_manifest = manifest.clone();
	let mut task = tokio::spawn(async move {
		client
			.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(target)
			.upload_id(logical)
			.multipart_upload(request_manifest)
			.send()
			.await
	});
	assert_eq!(control("barrier/wait", json!({"route":"B","barrier":"optional-preflight"})).await, 200);
	let early = tokio::time::timeout(Duration::from_secs(3), &mut task).await;
	assert_eq!(control("barrier/release", json!({"route":"B","barrier":"optional-preflight"})).await, 200);
	let fast = match early {
		Ok(r) => {
			r.unwrap().unwrap();
			true
		}
		Err(_) => {
			task.await.unwrap().unwrap();
			false
		}
	};
	let altered = sdk
		.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.mpu_object_size(42)
		.multipart_upload(manifest)
		.send()
		.await;
	let changed_rejected = altered.as_ref().is_err_and(|e| matches!(e.code(), Some("OperationAborted" | "InvalidRequest")));
	let _ = sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await;
	f.stop().await;
	assert!(fast, "first-copy ACK must arrive while the optional ListParts barrier is held");
	assert!(changed_rejected, "a cached Complete cannot accept changed request size");
}
