use super::{data, support::Fixture};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use uuid::Uuid;

#[tokio::test]
async fn t08_complete_two_parts_exact_bytes_metadata_and_same_manifest_retry() {
	Box::pin(complete()).await;
}

async fn complete() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let name = bucket.to_string();
	let key = format!("t08-complete-{}", Uuid::new_v4());
	let created = sdk
		.create_multipart_upload()
		.bucket(&name)
		.key(&key)
		.content_type("application/octet-stream")
		.metadata("note", "as-is")
		.send()
		.await
		.unwrap();
	let upload = created.upload_id().unwrap();
	let body1 = vec![49; 5 * 1024 * 1024];
	let body2 = vec![50; 1024 * 1024];
	let (a, b) = tokio::join!(
		sdk.upload_part()
			.bucket(&name)
			.key(&key)
			.upload_id(upload)
			.part_number(1)
			.content_length(body1.len() as i64)
			.body(body1.clone().into())
			.send(),
		sdk.upload_part()
			.bucket(&name)
			.key(&key)
			.upload_id(upload)
			.part_number(2)
			.content_length(body2.len() as i64)
			.body(body2.clone().into())
			.send()
	);
	let parts = vec![
		CompletedPart::builder().part_number(1).e_tag(a.unwrap().e_tag().unwrap()).build(),
		CompletedPart::builder().part_number(2).e_tag(b.unwrap().e_tag().unwrap()).build(),
	];
	let manifest = CompletedMultipartUpload::builder().set_parts(Some(parts.clone())).build();
	let done = sdk
		.complete_multipart_upload()
		.bucket(&name)
		.key(&key)
		.upload_id(upload)
		.multipart_upload(manifest.clone())
		.send()
		.await
		.unwrap();
	assert!(done.e_tag().unwrap().ends_with("-2\""));
	let retry = sdk
		.complete_multipart_upload()
		.bucket(&name)
		.key(&key)
		.upload_id(upload)
		.multipart_upload(manifest)
		.send()
		.await
		.unwrap();
	assert_eq!(retry.e_tag(), done.e_tag());
	assert_eq!(retry.version_id(), done.version_id());
	let different = sdk
		.complete_multipart_upload()
		.bucket(&name)
		.key(&key)
		.upload_id(upload)
		.multipart_upload(CompletedMultipartUpload::builder().parts(parts[1].clone()).build())
		.send()
		.await
		.unwrap_err();
	assert_eq!(different.code(), Some("OperationAborted"));
	let got = sdk.get_object().bucket(&name).key(&key).send().await.unwrap();
	assert_eq!(got.metadata().unwrap().get("note").map(String::as_str), Some("as-is"));
	let bytes = got.body.collect().await.unwrap().into_bytes();
	assert_eq!(bytes.len(), body1.len() + body2.len());
	assert_eq!(&bytes[..body1.len()], &body1);
	assert_eq!(&bytes[body1.len()..], &body2);
	let logical = Uuid::parse_str(upload).unwrap();
	let stored: Vec<u8> = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT r.sha256 FROM multipart_upload u JOIN object_revision r ON r.id=u.result_revision_id WHERE u.logical_upload_id=$1",
			&[&logical],
		)
		.await
		.unwrap()
		.get(0);
	use sha2::{Digest, Sha256};
	assert_eq!(stored, Sha256::digest(&bytes).to_vec());
	// Repair may lag ACK. Wait for both raw replicas and the owned native MPU cleanup.
	tokio::time::timeout(std::time::Duration::from_secs(20), async {
		loop {
			let mut ready = true;
			for (_, source) in &sources {
				match source.client.get_object().bucket(&source.descriptor.bucket).key(&key).send().await {
					Ok(raw) => {
						let raw = raw.body.collect().await.unwrap().into_bytes();
						ready &= raw == bytes;
					}
					Err(_) => ready = false,
				}
				ready &= source
					.client
					.list_multipart_uploads()
					.bucket(&source.descriptor.bucket)
					.prefix(&key)
					.send()
					.await
					.unwrap()
					.uploads()
					.is_empty();
			}
			if ready {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	})
	.await
	.unwrap();
	sdk.delete_object().bucket(&name).key(&key).send().await.unwrap();
	f.stop().await;
}
