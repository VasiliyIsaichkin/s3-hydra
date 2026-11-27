use super::{data, support::Fixture, versioned};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};

#[tokio::test]
async fn t08_copy_selects_logical_version_and_rejects_removed_version_and_marker() {
	Box::pin(versions()).await;
}
async fn versions() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let first = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key("copy-version-origin")
		.body(b"old selected bytes".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key("copy-version-origin")
		.body(b"new current".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key("copy-version-target")
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let copied = sdk
		.upload_part_copy()
		.bucket(bucket.to_string())
		.key("copy-version-target")
		.upload_id(&upload)
		.part_number(1)
		.copy_source(format!("{bucket}/copy-version-origin?versionId={}", first.version_id().unwrap()))
		.send()
		.await
		.unwrap();
	assert_eq!(copied.copy_source_version_id(), first.version_id());
	sdk.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key("copy-version-target")
		.upload_id(&upload)
		.multipart_upload(
			CompletedMultipartUpload::builder()
				.parts(
					CompletedPart::builder()
						.part_number(1)
						.e_tag(copied.copy_part_result().unwrap().e_tag().unwrap())
						.build(),
				)
				.build(),
		)
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	assert_eq!(
		sdk.get_object()
			.bucket(bucket.to_string())
			.key("copy-version-target")
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
			.as_ref(),
		b"old selected bytes"
	);
	sdk.delete_object()
		.bucket(bucket.to_string())
		.key("copy-version-origin")
		.version_id(first.version_id().unwrap())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let marker = sdk.delete_object().bucket(bucket.to_string()).key("copy-version-origin").send().await.unwrap();
	versioned::settled(&f, bucket).await;
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key("copy-missing")
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	for (version, code) in [
		(first.version_id().unwrap(), "NoSuchVersion"),
		(marker.version_id().unwrap(), "InvalidRequest"),
		("missing-version", "NoSuchVersion"),
	] {
		let error = sdk
			.upload_part_copy()
			.bucket(bucket.to_string())
			.key("copy-missing")
			.upload_id(&upload)
			.part_number(1)
			.copy_source(format!("{bucket}/copy-version-origin?versionId={version}"))
			.send()
			.await
			.unwrap_err();
		assert_eq!(error.code(), Some(code));
	}
	let error = sdk
		.upload_part_copy()
		.bucket(bucket.to_string())
		.key("copy-missing")
		.upload_id(&upload)
		.part_number(1)
		.copy_source(format!("{bucket}/copy-version-origin"))
		.send()
		.await
		.unwrap_err();
	assert_eq!(error.code(), Some("NoSuchKey"));
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key("copy-missing")
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	versioned::cleanup(&sources).await;
	f.stop().await;
}
