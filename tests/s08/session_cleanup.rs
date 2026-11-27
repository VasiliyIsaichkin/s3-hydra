use super::{data, support::Fixture};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t08_session_abort_cleans_known_uploads_after_source_rename_and_binding_disable() {
	Box::pin(cleanup_after_config()).await;
}

async fn cleanup_after_config() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-config-cleanup-{}", Uuid::new_v4());
	let created = sdk.create_multipart_upload().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	let upload = created.upload_id().unwrap();
	let logical = Uuid::parse_str(upload).unwrap();
	let admin = f.login().await;
	let path = format!("/sources/{}", sources[0].0);
	let before = f.call("GET", &path, json!({}), &admin, None, None).await;
	let patch = f
		.call(
			"PATCH",
			&path,
			json!({"name":"renamed-with-open-upload"}),
			&admin,
			before.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(patch.status, 202, "metadata rename remains an ordinary source update");
	tokio::time::timeout(Duration::from_secs(30), async {
		loop {
			let applied: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT config_generation>0 AND applied_config_generation=config_generation FROM source_connection WHERE id=$1",
					&[&sources[0].0],
				)
				.await
				.unwrap()
				.get(0);
			if applied {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("actual source apply must finish before cleanup is tested");
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE bucket_source SET desired_enabled=false WHERE bucket_id=$1 AND source_id=$2",
			&[&bucket, &sources[1].0],
		)
		.await
		.unwrap();
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	let settled = tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			let done: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT state='aborted' AND cleanup_state='clean' FROM multipart_upload WHERE logical_upload_id=$1",
					&[&logical],
				)
				.await
				.unwrap()
				.get(0);
			if done {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	let mut raw_clean = true;
	for (_, source) in &sources {
		let uploads = source
			.client
			.list_multipart_uploads()
			.bucket(&source.descriptor.bucket)
			.prefix(&key)
			.send()
			.await
			.unwrap();
		raw_clean &= uploads.uploads().is_empty();
		for item in uploads.uploads().iter().filter(|u| u.key() == Some(key.as_str())) {
			source
				.client
				.abort_multipart_upload()
				.bucket(&source.descriptor.bucket)
				.key(&key)
				.upload_id(item.upload_id().unwrap())
				.send()
				.await
				.unwrap();
		}
	}
	f.stop().await;
	assert!(
		settled && raw_clean,
		"cleanup uses durable physical identity and known UploadId, independently of metadata generation or binding enablement"
	);
}
