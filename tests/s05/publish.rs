pub use super::data::source;
use super::{
	auth::{client, own_key},
	support::Fixture,
};
use uuid::Uuid;

#[tokio::test]
async fn t05_publish_unapplied_source_config_is_not_dispatched() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (id, native) = source(&fixture, bucket, 0).await;
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE source_connection SET applied_config_generation=NULL WHERE id=$1", &[&id])
		.await
		.unwrap();
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	let result = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.body(b"not verified".to_vec().into())
		.send()
		.await;
	assert!(result.is_err(), "T05-GENERATION: desired config is not an applied source snapshot");
	assert!(native.client.head_object().bucket(&native.descriptor.bucket).key(&object).send().await.is_err());
	fixture.stop().await;
}

#[tokio::test]
async fn t05_publish_mpu_requires_preservation_evidence() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (id, native) = source(&fixture, bucket, 0).await;
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"DELETE FROM capability_evidence WHERE source_id=$1 AND feature='staging_preserves_current'",
			&[&id],
		)
		.await
		.unwrap();
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	let result = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.body(vec![9; 2 * 1024 * 1024].into())
		.send()
		.await;
	assert!(result.is_err(), "T05-MPU-CAP: no staging mutation without proof that old bytes survive Abort");
	assert!(native.client.head_object().bucket(&native.descriptor.bucket).key(&object).send().await.is_err());
	fixture.stop().await;
}

#[tokio::test]
async fn t05_publish_requires_current_source_capability_before_dispatch() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (source_id, native) = source(&fixture, bucket, 0).await;
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("DELETE FROM capability_evidence WHERE source_id=$1", &[&source_id])
		.await
		.unwrap();
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	let result = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.body(b"must not dispatch".to_vec().into())
		.send()
		.await;
	assert!(result.is_err(), "T05-CAPABILITY: active binding alone does not prove a current capability");
	assert!(native.client.head_object().bucket(&native.descriptor.bucket).key(&object).send().await.is_err());
	fixture.stop().await;
}

#[tokio::test]
async fn t05_integrity_rejects_bad_md5_without_overwriting_native_object() {
	use aws_sdk_s3::error::ProvideErrorMetadata;
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.body(b"previous".to_vec().into())
		.send()
		.await
		.unwrap();
	let result = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.content_md5("AAAAAAAAAAAAAAAAAAAAAA==")
		.body(b"corrupt".to_vec().into())
		.send()
		.await;
	let error = result.expect_err("bad digest must fail");
	assert_eq!(error.as_service_error().and_then(|e| e.code()), Some("BadDigest"));
	let old = native.client.get_object().bucket(&native.descriptor.bucket).key(&object).send().await.unwrap();
	assert_eq!(old.body.collect().await.unwrap().into_bytes().as_ref(), b"previous");
	let retry = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.body(b"valid retry".to_vec().into())
		.send()
		.await;
	assert!(retry.is_ok(), "definitely invalid input must release the Key for a valid next request");
	native
		.client
		.delete_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap();
	fixture.stop().await;
}

#[tokio::test]
async fn t05_publish_internal_multipart_stream_keeps_exact_bytes() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	let data: Vec<u8> = (0..(9 * 1024 * 1024)).map(|i| (i % 251) as u8).collect();
	let put = sdk.put_object().bucket(bucket.to_string()).key(&object).body(data.clone().into()).send().await;
	assert!(put.is_ok(), "9MiB PUT must use internal MPU and complete");
	let native_result = native.client.get_object().bucket(&native.descriptor.bucket).key(&object).send().await.unwrap();
	assert_eq!(native_result.body.collect().await.unwrap().into_bytes().as_ref(), data);
	let uploads = native.client.list_multipart_uploads().bucket(&native.descriptor.bucket).send().await.unwrap();
	assert!(!uploads.uploads().iter().any(|u| u.key() == Some(object.as_str())));
	native
		.client
		.delete_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap();
	fixture.stop().await;
}

#[tokio::test]
async fn t05_integrity_optional_crc_is_not_silently_ignored() {
	use aws_sdk_s3::error::ProvideErrorMetadata;
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	let result = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.checksum_crc32("AAAAAA==")
		.body(b"payload".to_vec().into())
		.send()
		.await;
	assert!(result.is_err(), "a wrong explicit CRC32 cannot be acknowledged");
	assert_eq!(result.err().unwrap().as_service_error().and_then(|e| e.code()), Some("BadDigest"));
	assert!(native.client.head_object().bucket(&native.descriptor.bucket).key(&object).send().await.is_err());
	fixture.stop().await;
}

#[tokio::test]
async fn t05_publish_unsupported_encryption_is_not_silently_ignored() {
	use aws_sdk_s3::error::ProvideErrorMetadata;
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	let result = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.server_side_encryption(aws_sdk_s3::types::ServerSideEncryption::Aes256)
		.body(b"payload".to_vec().into())
		.send()
		.await;
	assert!(result.is_err(), "an unimplemented encryption policy cannot return success");
	assert_eq!(result.err().unwrap().as_service_error().and_then(|e| e.code()), Some("NotImplemented"));
	assert!(native.client.head_object().bucket(&native.descriptor.bucket).key(&object).send().await.is_err());
	fixture.stop().await;
}

#[tokio::test]
async fn t05_publish_conditions_use_logical_etag_before_native_mutation() {
	use aws_sdk_s3::error::ProvideErrorMetadata;
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	let first = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.body(b"first".to_vec().into())
		.send()
		.await
		.unwrap();
	let bad = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.if_match("\"wrong\"")
		.body(b"bad".to_vec().into())
		.send()
		.await;
	assert!(bad.is_err(), "logical If-Match failure must not publish");
	assert_eq!(bad.err().unwrap().as_service_error().and_then(|e| e.code()), Some("PreconditionFailed"));
	let none = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.if_none_match("*")
		.body(b"bad".to_vec().into())
		.send()
		.await;
	assert_eq!(none.err().unwrap().as_service_error().and_then(|e| e.code()), Some("PreconditionFailed"));
	assert!(
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(&object)
			.if_match(first.e_tag().unwrap())
			.body(b"second".to_vec().into())
			.send()
			.await
			.is_ok()
	);
	let result = native.client.get_object().bucket(&native.descriptor.bucket).key(&object).send().await.unwrap();
	assert_eq!(result.body.collect().await.unwrap().into_bytes().as_ref(), b"second");
	native
		.client
		.delete_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap();
	fixture.stop().await;
}

#[tokio::test]
async fn t05_publish_completed_native_copy_and_pg_receipt() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	let data = b"local exact bytes: \x00\x01\xff".to_vec();
	let result = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.content_type("application/octet-stream")
		.metadata("owner", "fixture")
		.body(data.clone().into())
		.send()
		.await;
	assert!(result.is_ok(), "T05-PUBLISH: PUT requires completed native copy and PG receipt");
	let raw = native.client.get_object().bucket(&native.descriptor.bucket).key(&object).send().await.unwrap();
	assert_eq!(raw.metadata().unwrap().get("owner").map(String::as_str), Some("fixture"));
	assert_eq!(raw.body.collect().await.unwrap().into_bytes().as_ref(), data);
	let db = fixture.state.pool.get().await.unwrap();
	let verified: bool = db.query_one("SELECT EXISTS(SELECT 1 FROM object_head h JOIN replica_state r ON r.revision_id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND h.state='live' AND r.state='verified')",&[&bucket,&object.as_bytes()]).await.unwrap().get(0);
	assert!(verified, "HTTP success must have durable verified replica mapping");
	native
		.client
		.delete_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap();
	drop(db);
	fixture.stop().await;
}
