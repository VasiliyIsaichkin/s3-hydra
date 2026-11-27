use super::{
	control,
	data::{client, own_key, source},
	support::Fixture,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_recovery_expired_prepublish_grant_is_revoked_and_exact_upload_aborted() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (b_id, b) = source(&f, bucket, 1).await;
	for (id, native) in [(a_id, &a), (b_id, &b)] {
		let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), id, 0, 0).await.unwrap();
		let mut probe = s3_hydra::sources::probe::Probe {
			native,
			journal: &journal,
			evidence: Vec::new(),
		};
		let controls = probe.multipart("unused").await;
		let clean = probe.cleanup().await;
		controls.unwrap();
		clean.unwrap();
	}
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = client(
		f.config.config.listeners.s3,
		keys["sensitive"]["accessKeyId"].as_str().unwrap(),
		keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let key = format!("t06-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"previous".to_vec().into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(8), async { loop {
		let count:i64 = f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'", &[&bucket, &key.as_bytes()]).await.unwrap().get(0);
		if count == 2 { break; }
		tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	let barrier = format!("part2-{key}");
	assert_eq!(control("fault", json!({"route":"B","fault":{"kind":"barrier","barrier":barrier,"method":"PUT","path":format!("/{}/{key}",b.descriptor.bucket),"queryKey":"partNumber","queryValue":"2"}})).await, 200);
	let bytes: Vec<u8> = (0..9 * 1048576).map(|i| ((i * 31) ^ (i >> 7) ^ 606) as u8).collect();
	let writer = sdk.clone();
	let name = key.clone();
	let data = bytes.clone();
	let writing = tokio::spawn(async move { writer.put_object().bucket(bucket.to_string()).key(name).body(data.into()).send().await });
	assert_eq!(control("barrier/wait", json!({"route":"B","barrier":barrier})).await, 200);
	writing.await.unwrap().unwrap();
	let row = f.state.pool.get().await.unwrap().query_one("SELECT m.id,m.native_upload_id FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id JOIN object_head h ON h.head_revision_id=o.result_revision_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3 AND m.request_phase='staging' AND m.completion_authorized", &[&bucket, &key.as_bytes(), &b_id]).await.unwrap();
	let attempt: Uuid = row.get(0);
	let upload: String = row.get(1);
	let blocked = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"must-not-overwrite".to_vec().into())
		.send()
		.await
		.unwrap_err();
	assert_eq!(blocked.code(), Some("OperationAborted"));
	assert_eq!(control("stop", json!({"index":0,"hard":true})).await, 200);
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE mutation_attempt SET worker_lease_until=clock_timestamp()-interval '1 second' WHERE id=$1",
			&[&attempt],
		)
		.await
		.unwrap();
	assert_eq!(control("fault/clear", json!({"route":"B"})).await, 200);
	let cleaned = tokio::time::timeout(Duration::from_secs(10), async { loop {
		let done:bool = f.state.pool.get().await.unwrap().query_one("SELECT request_phase='aborted' AND NOT completion_authorized FROM mutation_attempt WHERE id=$1", &[&attempt]).await.unwrap().get(0);
		let copies:i64 = f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'", &[&bucket, &key.as_bytes()]).await.unwrap().get(0);
		if done && copies == 2 { break; }
		tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await;
	assert_eq!(control("restart", json!({"index":0})).await, 200);
	let mut exact = true;
	for native in [&a, &b] {
		let value = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
		exact &= value.body.collect().await.unwrap().into_bytes().as_ref() == bytes;
		let uploads = native
			.client
			.list_multipart_uploads()
			.bucket(&native.descriptor.bucket)
			.prefix(&key)
			.send()
			.await
			.unwrap();
		exact &= !uploads.uploads().iter().any(|u| u.key() == Some(key.as_str()));
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	if cleaned.is_err() {
		let _ = b
			.client
			.abort_multipart_upload()
			.bucket(&b.descriptor.bucket)
			.key(&key)
			.upload_id(&upload)
			.send()
			.await;
	}
	f.stop().await;

	assert!(
		cleaned.is_ok() && exact,
		"another instance must revoke only expired prepublish permission, abort the exact MPU and repair from A"
	);
}
