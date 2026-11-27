use super::{control::control, data, support::Fixture};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t08_session_abort_cleanup_survives_both_processes_lost_after_dispatch() {
	Box::pin(restart()).await;
}

async fn restart() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-abort-restart-{}", Uuid::new_v4());
	let created = sdk.create_multipart_upload().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	let upload = created.upload_id.unwrap();
	let id = Uuid::parse_str(&upload).unwrap();
	assert_eq!(control("fault",json!({"route":"A","fault":{"kind":"barrier","barrier":"abort-restart","method":"DELETE","path":format!("/{}/{key}",sources[0].1.descriptor.bucket),"queryKey":"uploadId"}})).await,200);
	let target = key.clone();
	let request = tokio::spawn(async move {
		sdk.abort_multipart_upload()
			.bucket(bucket.to_string())
			.key(target)
			.upload_id(upload)
			.send()
			.await
	});
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"abort-restart"})).await, 200);
	for index in [0, 1] {
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	}
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"abort-restart"})).await, 200);
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE multipart_source SET lease_until=clock_timestamp()-interval '1 second',next_attempt_at=clock_timestamp() WHERE upload_id=$1",
			&[&id],
		)
		.await
		.unwrap();
	for index in [0, 1] {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	let _ = tokio::time::timeout(Duration::from_secs(1), request).await;
	wait_clean(&f, id).await;
	for (_, source) in &sources {
		assert!(
			source
				.client
				.list_multipart_uploads()
				.bucket(&source.descriptor.bucket)
				.prefix(&key)
				.send()
				.await
				.unwrap()
				.uploads()
				.is_empty()
		);
	}
	f.stop().await;
}

#[tokio::test]
async fn t08_session_credential_profile_change_is_blocked_while_native_uploads_need_that_identity() {
	Box::pin(profile_guard()).await;
}

async fn profile_guard() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, native) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-profile-{}", Uuid::new_v4());
	let created = sdk.create_multipart_upload().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	let admin = f.login().await;
	let credential = f
		.call(
			"POST",
			"/credentials",
			json!({"name":"unused-profile","keyPair":{"accessKeyId":format!("unused-{}",Uuid::new_v4()),"secretAccessKey":"synthetic-s08-not-sent"}}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(credential.status, 201);
	let path = format!("/sources/{source}");
	let before = f.call("GET", &path, json!({}), &admin, None, None).await;
	let changed = f
		.call(
			"PATCH",
			&path,
			json!({"credentialId":credential.body["id"]}),
			&admin,
			before.body["revision"].as_str(),
			None,
		)
		.await;
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(created.upload_id().unwrap())
		.send()
		.await
		.unwrap();
	assert!(
		native
			.client
			.list_multipart_uploads()
			.bucket(&native.descriptor.bucket)
			.prefix(&key)
			.send()
			.await
			.unwrap()
			.uploads()
			.is_empty()
	);
	f.stop().await;
	assert_eq!(changed.status, 409);
	assert_eq!(changed.body["code"], "ResourceBusy");
}

async fn wait_clean(f: &Fixture, id: Uuid) {
	tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			let done: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT state='aborted' AND cleanup_state='clean' FROM multipart_upload WHERE logical_upload_id=$1",
					&[&id],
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
	.expect("a new process must finish the durable cleanup obligation");
}
