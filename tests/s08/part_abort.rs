use super::{control::control, data, support::Fixture};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn t08_parts_abort_does_not_claim_clean_before_a_dispatched_part_ends() {
	Box::pin(abort_late()).await;
}

async fn abort_late() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = data::source(&f, bucket, 0).await;
	let _ = data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-late-part-abort-{}", Uuid::new_v4());
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let id = Uuid::parse_str(&upload).unwrap();
	assert_eq!(control("fault",json!({"route":"A","fault":{"kind":"barrier","barrier":"part-abort","method":"PUT","path":format!("/{}/{key}",a.descriptor.bucket),"queryKey":"partNumber","queryValue":"1"}})).await,200);
	let client = sdk.clone();
	let target = key.clone();
	let native = upload.clone();
	let part = tokio::spawn(async move {
		client
			.upload_part()
			.bucket(bucket.to_string())
			.key(target)
			.upload_id(native)
			.part_number(1)
			.body(vec![7; 1048576].into())
			.send()
			.await
	});
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"part-abort"})).await, 200);
	part.await.unwrap().unwrap(); // The intact B anchor may ACK while A is held.
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.send()
		.await
		.unwrap();
	let premature:bool=f.state.pool.get().await.unwrap().query_one("SELECT cleanup_state='clean' AND EXISTS(SELECT 1 FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=u.logical_upload_id AND n.state='dispatched') FROM multipart_upload u WHERE logical_upload_id=$1",&[&id]).await.unwrap().get(0);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"part-abort"})).await, 200);
	let settled=tokio::time::timeout(std::time::Duration::from_secs(5),async {loop {
		let done:bool=f.state.pool.get().await.unwrap().query_one("SELECT state='aborted' AND cleanup_state='clean' AND NOT EXISTS(SELECT 1 FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=u.logical_upload_id AND n.state IN ('dispatched','indeterminate')) FROM multipart_upload u WHERE logical_upload_id=$1",&[&id]).await.unwrap().get(0);
		if done {break;}tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	}}).await.is_ok();
	f.stop().await;
	assert!(!premature, "NoSuchUpload after Abort cannot settle a still dispatched part transport");
	assert!(settled, "late terminal part receipt must reschedule exact native cleanup");
}
