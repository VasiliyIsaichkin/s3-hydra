use super::{data, support::Fixture};
use aws_sdk_s3::error::ProvideErrorMetadata;
use uuid::Uuid;

#[tokio::test]
async fn t08_parts_invalid_empty_replacement_has_no_native_dispatch_and_preserves_the_old_anchor() {
	Box::pin(empty_replacement()).await;
}

async fn empty_replacement() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let _sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-empty-digest-{}", Uuid::new_v4());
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
		.body(vec![7; 1048576].into())
		.send()
		.await
		.unwrap();
	wait_native(&f, id).await;
	let bad = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.content_md5("AAAAAAAAAAAAAAAAAAAAAA==")
		.body(Vec::new().into())
		.send()
		.await;
	let anchors: i32 = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT cardinality(anchor_sources) FROM multipart_upload WHERE logical_upload_id=$1", &[&id])
		.await
		.unwrap()
		.get(0);
	let dispatched:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=$1 AND w.generation=2 AND n.state='dispatched'",&[&id]).await.unwrap().get(0);
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	f.stop().await;
	assert_eq!(bad.unwrap_err().code(), Some("BadDigest"));
	assert_eq!(dispatched, 0);
	assert_eq!(
		anchors, 2,
		"a rejected empty body never reached native IO, so its previous mappings remain valid"
	);
}

#[tokio::test]
async fn t08_parts_zero_length_and_number_10000_work_and_10001_is_rejected() {
	Box::pin(zero()).await;
}

async fn zero() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let _source = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-zero-{}", Uuid::new_v4());
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let valid = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(10000)
		.body(Vec::new().into())
		.send()
		.await;
	let invalid = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(10001)
		.body(Vec::new().into())
		.send()
		.await;
	let parts = sdk.list_parts().bucket(bucket.to_string()).key(&key).upload_id(&upload).send().await.unwrap();
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	f.stop().await;
	assert_eq!(valid.unwrap().e_tag(), Some("\"d41d8cd98f00b204e9800998ecf8427e\""));
	assert!(invalid.is_err());
	assert_eq!(parts.parts().len(), 1);
	assert_eq!(parts.parts()[0].part_number(), Some(10000));
	assert_eq!(parts.parts()[0].size(), Some(0));
}

async fn wait_native(f: &Fixture, id: Uuid) {
	tokio::time::timeout(std::time::Duration::from_secs(5),async{loop {
		let done:bool=f.state.pool.get().await.unwrap().query_one("SELECT NOT EXISTS(SELECT 1 FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=$1 AND n.state IN ('prepared','dispatched'))",&[&id]).await.unwrap().get(0);
		if done {break;}tokio::time::sleep(std::time::Duration::from_millis(10)).await;
	}}).await.unwrap();
}
