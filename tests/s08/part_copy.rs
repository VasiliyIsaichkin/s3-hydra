use super::{control::control, data, support::Fixture};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use sha2::Digest;
use uuid::Uuid;

#[tokio::test]
async fn t08_copy_part_preserves_selected_range_and_create_metadata() {
	Box::pin(copy()).await;
}
async fn copy() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let _sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let source = format!("t08-copy-origin-{}", Uuid::new_v4());
	let destination = format!("t08-copy-destination-{}", Uuid::new_v4());
	let mut bytes = vec![0_u8; 6 * 1048576];
	for (i, b) in bytes.iter_mut().enumerate() {
		*b = (i % 251) as u8;
	}
	let original = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&source)
		.body(bytes.clone().into())
		.send()
		.await
		.unwrap();
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&destination)
		.metadata("preserved", "create")
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let copied = sdk
		.upload_part_copy()
		.bucket(bucket.to_string())
		.key(&destination)
		.upload_id(&upload)
		.part_number(1)
		.copy_source(format!("{bucket}/{source}"))
		.copy_source_range("bytes=127-65535")
		.copy_source_if_match(original.e_tag().unwrap())
		.send()
		.await;
	let error = copied.as_ref().err().and_then(|e| e.code()).map(str::to_owned);
	let mut verified = false;
	if let Ok(copied) = copied {
		for range in ["bytes=1-", "bytes=-3", "bytes=2-1", "bytes=0-99999999", "bytes=0-1,3-4"] {
			assert!(
				sdk.upload_part_copy()
					.bucket(bucket.to_string())
					.key(&destination)
					.upload_id(&upload)
					.part_number(2)
					.copy_source(format!("{bucket}/{source}"))
					.copy_source_range(range)
					.send()
					.await
					.is_err(),
				"{range}"
			);
		}
		let failed = sdk
			.upload_part_copy()
			.bucket(bucket.to_string())
			.key(&destination)
			.upload_id(&upload)
			.part_number(2)
			.copy_source(format!("{bucket}/{source}"))
			.copy_source_if_match("\"wrong\"")
			.send()
			.await
			.unwrap_err();
		assert_eq!(failed.code(), Some("PreconditionFailed"));
		for mode in 0..3 {
			let mut r = sdk
				.upload_part_copy()
				.bucket(bucket.to_string())
				.key(&destination)
				.upload_id(&upload)
				.part_number(2)
				.copy_source(format!("{bucket}/{source}"));
			r = match mode {
				0 => r.copy_source_if_none_match(original.e_tag().unwrap()),
				1 => r.copy_source_if_modified_since(aws_sdk_s3::primitives::DateTime::from_secs(4102444800)),
				_ => r.copy_source_if_unmodified_since(aws_sdk_s3::primitives::DateTime::from_secs(1)),
			};
			assert_eq!(r.send().await.unwrap_err().code(), Some("PreconditionFailed"));
		}
		assert_eq!(control("fault",serde_json::json!({"route":"A","fault":{"kind":"reset-body","afterBytes":131071,"method":"GET","path":format!("/{}/{source}",_sources[0].1.descriptor.bucket),"queryKey":"x-id","queryValue":"GetObject"}})).await,200);
		let fallback = sdk
			.upload_part_copy()
			.bucket(bucket.to_string())
			.key(&destination)
			.upload_id(&upload)
			.part_number(2)
			.copy_source(format!("{bucket}/{source}"))
			.send()
			.await
			.unwrap();
		let expected = format!("\"{}\"", md5::Md5::digest(&bytes).iter().map(|b| format!("{b:02x}")).collect::<String>());
		assert_eq!(fallback.copy_part_result().unwrap().e_tag(), Some(expected.as_str()));
		sdk.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(&destination)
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
		let result = sdk.get_object().bucket(bucket.to_string()).key(&destination).send().await.unwrap();
		assert_eq!(result.metadata().unwrap()["preserved"], "create");
		verified = result.body.collect().await.unwrap().into_bytes().as_ref() == &bytes[127..=65535];
	} else {
		let _ = sdk
			.abort_multipart_upload()
			.bucket(bucket.to_string())
			.key(&destination)
			.upload_id(upload)
			.send()
			.await;
	}
	f.stop().await;
	assert!(verified, "UploadPartCopy bounded read must preserve bytes and metadata, error={error:?}");
}
