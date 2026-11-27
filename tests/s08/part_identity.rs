use super::{control::tcp, data, support::Fixture};
use uuid::Uuid;

#[tokio::test]
async fn t08_parts_nosuchupload_invalidates_the_whole_native_anchor() {
	Box::pin(missing()).await;
}

async fn missing() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, a) = data::source(&f, bucket, 0).await;
	let _ = data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-missing-native-{}", Uuid::new_v4());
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
	sdk.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(vec![1; 1048576].into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(3),async{loop {
		let done:bool=f.state.pool.get().await.unwrap().query_one("SELECT NOT EXISTS(SELECT 1 FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=$1 AND n.state IN ('prepared','dispatched'))",&[&id]).await.unwrap().get(0);
		if done {break;}tokio::time::sleep(std::time::Duration::from_millis(10)).await;
	}}).await.unwrap();
	let native: String = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT native_upload_id FROM multipart_source WHERE upload_id=$1 AND source_id=$2",
			&[&id, &source],
		)
		.await
		.unwrap()
		.get(0);
	a.client
		.abort_multipart_upload()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.upload_id(&native)
		.send()
		.await
		.unwrap();
	tcp("edge-B", false).await;
	let replaced = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(vec![2; 1048576].into())
		.send()
		.await;
	tcp("edge-B", true).await;
	let claimed: bool = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT $2=ANY(anchor_sources) FROM multipart_upload WHERE logical_upload_id=$1",
			&[&id, &source],
		)
		.await
		.unwrap()
		.get(0);
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	f.stop().await;
	assert!(replaced.is_err());
	assert!(
		!claimed,
		"NoSuchUpload disproves the entire exact native MPU; previous_mapping cannot restore its anchor"
	);
}
