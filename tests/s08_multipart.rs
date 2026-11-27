#![deny(unsafe_code)]

#[path = "s08/checksum_rejections.rs"]
mod checksum_rejections;
#[path = "s08/checksums.rs"]
mod checksums;
#[path = "s08/completion.rs"]
mod completion;
#[path = "s08/completion_faults.rs"]
mod completion_faults;
#[path = "s08/completion_parallel.rs"]
mod completion_parallel;
#[path = "s08/completion_races.rs"]
mod completion_races;
#[path = "s08/completion_recovery.rs"]
mod completion_recovery;
#[path = "s08/completion_sources.rs"]
mod completion_sources;
#[path = "s08/completion_validation.rs"]
mod completion_validation;
use support::lifecycle::fixture_control as control;
#[path = "s08/copy_scope.rs"]
mod copy_scope;
#[path = "s08/copy_versions.rs"]
mod copy_versions;
#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[path = "s08/diagnose_checksum.rs"]
mod diagnose_checksum;
#[path = "s08/exact_keys.rs"]
mod exact_keys;
#[path = "s08/handoff.rs"]
mod handoff;
#[path = "s08/ownership_races.rs"]
mod ownership_races;
#[path = "s08/part_abort.rs"]
mod part_abort;
#[path = "s08/part_copy.rs"]
mod part_copy;
#[path = "s08/part_identity.rs"]
mod part_identity;
#[path = "s08/part_integrity.rs"]
mod part_integrity;
#[path = "s08/parts.rs"]
mod parts;
#[path = "s08/protocol.rs"]
mod protocol;
#[path = "s08/session_cleanup.rs"]
mod session_cleanup;
#[path = "s08/session_races.rs"]
mod session_races;
#[path = "s08/session_restart.rs"]
mod session_restart;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
#[path = "s08/upload_listing.rs"]
mod upload_listing;
#[path = "s08/verification_parallel.rs"]
mod verification_parallel;
#[allow(dead_code)]
#[path = "shared/versioned.rs"]
mod versioned;

use aws_sdk_s3::error::ProvideErrorMetadata;
use support::Fixture;
use uuid::Uuid;

#[tokio::test]
async fn t08_session_empty_upload_is_durable_owned_and_aborted_without_touching_current() {
	Box::pin(empty_session()).await;
}

async fn empty_session() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let full = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &full, bucket);
	let key = format!("t08-empty-{}", Uuid::new_v4());
	for (_, source) in &sources {
		source
			.client
			.put_object()
			.bucket(&source.descriptor.bucket)
			.key(&key)
			.body(b"existing-object".to_vec().into())
			.send()
			.await
			.unwrap();
	}
	let created = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.content_type("application/octet-stream")
		.metadata("user-note", "unchanged")
		.send()
		.await
		.unwrap();
	let upload = created.upload_id().unwrap();
	let logical = Uuid::parse_str(upload).expect("client UploadId must be a logical session ID");
	let parts = sdk.list_parts().bucket(bucket.to_string()).key(&key).upload_id(upload).send().await.unwrap();
	assert!(parts.parts().is_empty());
	assert_eq!(parts.upload_id(), Some(upload));
	let listed = sdk.list_multipart_uploads().bucket(bucket.to_string()).prefix(&key).send().await.unwrap();
	assert_eq!(listed.uploads().len(), 1);
	assert_eq!(listed.uploads()[0].upload_id(), Some(upload));
	let other = data::own_key(&f, bucket, "read_write").await;
	let stranger = data::lb_client(&f, &other, bucket);
	let denied = stranger
		.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(upload)
		.send()
		.await
		.unwrap_err();
	assert!(matches!(denied.code(), Some("AccessDenied" | "NoSuchUpload")));
	let hidden = stranger.list_multipart_uploads().bucket(bucket.to_string()).prefix(&key).send().await.unwrap();
	assert!(hidden.uploads().is_empty(), "foreign sessions must not leak through bucket listing");
	let db = f.state.pool.get().await.unwrap();
	let mappings = db
		.query("SELECT native_upload_id FROM multipart_source WHERE upload_id=$1", &[&logical])
		.await
		.unwrap();
	assert_eq!(mappings.len(), 2, "both local native uploads must have durable mappings before teardown");
	assert!(mappings.iter().all(|r| r.get::<_, String>(0) != upload));
	drop(db);
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	let after = sdk.list_multipart_uploads().bucket(bucket.to_string()).prefix(&key).send().await.unwrap();
	assert!(after.uploads().is_empty());
	for (_, source) in &sources {
		let uploads = source
			.client
			.list_multipart_uploads()
			.bucket(&source.descriptor.bucket)
			.prefix(&key)
			.send()
			.await
			.unwrap();
		assert!(uploads.uploads().is_empty(), "Abort must clean native uploads even when no parts exist");
		let raw = source
			.client
			.get_object()
			.bucket(&source.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes();
		assert_eq!(raw.as_ref(), b"existing-object");
		source.client.delete_object().bucket(&source.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
}
