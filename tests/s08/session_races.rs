use super::{control::control, data, support::Fixture};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t08_session_never_dispatched_create_is_reaped_without_unknown_native_work() {
	Box::pin(never_dispatched()).await;
}

async fn never_dispatched() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let _ = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-prepared-create-{}", Uuid::new_v4());
	let created = sdk.create_multipart_upload().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	let original = Uuid::parse_str(created.upload_id().unwrap()).unwrap();
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(original.to_string())
		.send()
		.await
		.unwrap();
	let upload = Uuid::new_v4();
	let db = f.state.pool.get().await.unwrap();
	// Model a crash after durable intents, before any native Create dispatch.
	db.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,metadata,policy_context,state,last_activity_at,created_by_material,expected_parents,anchor_sources) SELECT $2,bucket_id,key_bytes,principal_id,metadata,policy_context,'creating',clock_timestamp()-interval '61 seconds',created_by_material,expected_parents,anchor_sources FROM multipart_upload WHERE logical_upload_id=$1", &[&original,&upload]).await.unwrap();
	db.execute("INSERT INTO multipart_source(upload_id,source_id,generation,config_generation,credential_generation,state,native_part_etags) SELECT $2,source_id,0,config_generation,credential_generation,'prepared','{}'::jsonb FROM multipart_source WHERE upload_id=$1", &[&original,&upload]).await.unwrap();
	drop(db);
	let settled = tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			let clean: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT state='aborted' AND cleanup_state='clean' FROM multipart_upload WHERE logical_upload_id=$1",
					&[&upload],
				)
				.await
				.unwrap()
				.get(0);
			if clean {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	f.stop().await;
	assert!(settled, "prepared intents grant no native dispatch and need no guessed cleanup");
}

#[tokio::test]
async fn t08_session_late_create_receipt_cannot_reopen_a_reaped_session_or_lose_its_native_id() {
	Box::pin(late_create()).await;
}

async fn late_create() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-late-create-{}", Uuid::new_v4());
	for (route, (_, source)) in ["A", "B"].into_iter().zip(&sources) {
		assert_eq!(control("fault",json!({"route":route,"fault":{"kind":"barrier","barrier":format!("create-{route}"),"method":"POST","path":format!("/{}/{key}",source.descriptor.bucket),"queryKey":"uploads"}})).await,200);
	}
	let target = key.clone();
	let request = tokio::spawn(async move { sdk.create_multipart_upload().bucket(bucket.to_string()).key(target).send().await });
	let (a, b) = tokio::join!(
		control("barrier/wait", json!({"route":"A","barrier":"create-A"})),
		control("barrier/wait", json!({"route":"B","barrier":"create-B"}))
	);
	assert_eq!((a, b), (200, 200));
	let db = f.state.pool.get().await.unwrap();
	let upload:Uuid=db.query_one("UPDATE multipart_upload SET last_activity_at=clock_timestamp()-interval '61 seconds' WHERE bucket_id=$1 AND key_bytes=$2 AND state='creating' RETURNING logical_upload_id",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
	drop(db);
	tokio::time::timeout(Duration::from_secs(2), async {
		loop {
			let phase: String = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT state FROM multipart_upload WHERE logical_upload_id=$1", &[&upload])
				.await
				.unwrap()
				.get(0);
			if phase == "aborting" {
				break;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
	})
	.await
	.unwrap();
	for route in ["A", "B"] {
		assert_eq!(
			control("barrier/release", json!({"route":route,"barrier":format!("create-{route}")})).await,
			200
		);
	}
	let result = request.await.unwrap();
	let settled = tokio::time::timeout(Duration::from_secs(4), async {
		loop {
			let done: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT state='aborted' AND cleanup_state='clean' FROM multipart_upload WHERE logical_upload_id=$1",
					&[&upload],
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
	let phase: String = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT state FROM multipart_upload WHERE logical_upload_id=$1", &[&upload])
		.await
		.unwrap()
		.get(0);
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
		// Exact own-Key fixture teardown also runs after a semantic RED.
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
		result.is_err() && phase != "open",
		"late Create must not reopen a revoked session; phase={phase}"
	);
	assert!(settled && raw_clean, "late known native IDs must remain durable and be cleaned by the service");
}
