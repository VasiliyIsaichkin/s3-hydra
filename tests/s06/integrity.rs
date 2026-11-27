use super::{
	data::{lb_client, own_key, source},
	support::Fixture,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_integrity_bad_large_body_preserves_both_copies_and_cleans_mpu() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, a) = source(&fixture, bucket, 0).await;
	let (_, b) = source(&fixture, bucket, 1).await;
	let keys = own_key(&fixture, bucket, "read_write").await;
	let sdk = lb_client(&fixture, &keys, bucket);
	let key = format!("t06-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"previous".to_vec().into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(8),async {loop {
        let copies:i64=fixture.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'", &[&bucket,&key.as_bytes()]).await.unwrap().get(0);
        if copies==2{break;}tokio::time::sleep(Duration::from_millis(20)).await;
    }}).await.unwrap();
	let failed = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.content_md5("AAAAAAAAAAAAAAAAAAAAAA==")
		.body(vec![0x3d; 9 * 1024 * 1024].into())
		.send()
		.await;
	assert_eq!(failed.unwrap_err().as_service_error().and_then(|e| e.code()), Some("BadDigest"));
	for native in [&a, &b] {
		let get = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
		assert_eq!(get.body.collect().await.unwrap().into_bytes().as_ref(), b"previous");
		tokio::time::timeout(Duration::from_secs(8), async {
			loop {
				let uploads = native
					.client
					.list_multipart_uploads()
					.bucket(&native.descriptor.bucket)
					.prefix(&key)
					.send()
					.await
					.unwrap();
				if uploads.uploads().is_empty() {
					break;
				}
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.expect("own staged uploads must be aborted after invalid EOF");
	}
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"retry-after-rejected-input".to_vec().into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(8),async {loop {
        let copies:i64=fixture.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'", &[&bucket,&key.as_bytes()]).await.unwrap().get(0);
        if copies==2{break;}tokio::time::sleep(Duration::from_millis(20)).await;
    }}).await.unwrap();
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	fixture.stop().await;
}
