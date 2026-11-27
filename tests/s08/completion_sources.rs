use super::{control::tcp, data, support::Fixture};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use uuid::Uuid;

#[tokio::test]
async fn t08_complete_subset_uses_a_source_without_all_unselected_parts() {
	Box::pin(subset()).await;
}

async fn subset() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-subset-{}", Uuid::new_v4());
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
	let first = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(vec![7; 1048576].into())
		.send()
		.await
		.unwrap();
	wait_parts(&f, id).await;
	tcp("edge-B", false).await;
	sdk.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(2)
		.body(vec![8; 1048576].into())
		.send()
		.await
		.unwrap();
	wait_parts(&f, id).await;
	tcp("edge-B", true).await;
	data::restore_source_after_fault(&f, sources[1].0).await;
	tcp("edge-A", false).await;
	let completed = sdk
		.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.multipart_upload(
			CompletedMultipartUpload::builder()
				.parts(CompletedPart::builder().part_number(1).e_tag(first.e_tag().unwrap()).build())
				.build(),
		)
		.send()
		.await;
	tcp("edge-A", true).await;
	if completed.is_ok() {
		let body = sdk
			.get_object()
			.bucket(bucket.to_string())
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes();
		assert_eq!(body.as_ref(), vec![7; 1048576]);
		wait_clean(&f, id).await;
		sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	} else {
		let _ = sdk.abort_multipart_upload().bucket(bucket.to_string()).key(&key).upload_id(upload).send().await;
	}
	f.stop().await;
	assert!(completed.is_ok(), "B has the entire selected manifest even though it lacks unselected part2");
}

#[tokio::test]
async fn t08_complete_cleans_quarantined_native_sessions_too() {
	Box::pin(quarantined()).await;
}

async fn quarantined() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let _ = data::source(&f, bucket, 0).await;
	let (b, source) = data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-complete-quarantine-{}", Uuid::new_v4());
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
	let first = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(vec![9; 1048576].into())
		.send()
		.await
		.unwrap();
	wait_parts(&f, id).await;
	let native: String = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT native_upload_id FROM multipart_source WHERE upload_id=$1 AND source_id=$2", &[&id, &b])
		.await
		.unwrap()
		.get(0);
	source
		.client
		.abort_multipart_upload()
		.bucket(&source.descriptor.bucket)
		.key(&key)
		.upload_id(native)
		.send()
		.await
		.unwrap();
	sdk.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(2)
		.body(vec![10; 1048576].into())
		.send()
		.await
		.unwrap();
	wait_parts(&f, id).await;
	let phase: String = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT state FROM multipart_source WHERE upload_id=$1 AND source_id=$2", &[&id, &b])
		.await
		.unwrap()
		.get(0);
	assert_eq!(phase, "quarantined");
	sdk.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.multipart_upload(
			CompletedMultipartUpload::builder()
				.parts(CompletedPart::builder().part_number(1).e_tag(first.e_tag().unwrap()).build())
				.build(),
		)
		.send()
		.await
		.unwrap();
	let clean = tokio::time::timeout(std::time::Duration::from_secs(4), wait_clean(&f, id)).await.is_ok();
	if clean {
		sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	}
	f.stop().await;
	assert!(
		clean,
		"a known quarantined UploadId still has a cleanup obligation after successful Complete elsewhere"
	);
}

async fn wait_parts(f: &Fixture, id: Uuid) {
	tokio::time::timeout(std::time::Duration::from_secs(4),async{loop {
		let done:bool=f.state.pool.get().await.unwrap().query_one("SELECT NOT EXISTS(SELECT 1 FROM multipart_part_write w JOIN multipart_part_native n ON n.write_id=w.id WHERE w.upload_id=$1 AND n.state IN ('prepared','dispatched'))",&[&id]).await.unwrap().get(0);
		if done {break;}tokio::time::sleep(std::time::Duration::from_millis(10)).await;
	}}).await.unwrap();
}

async fn wait_clean(f: &Fixture, id: Uuid) {
	tokio::time::timeout(std::time::Duration::from_secs(15), async {
		loop {
			let done: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT cleanup_state='clean' AND NOT EXISTS(SELECT 1 FROM repair_job j WHERE j.revision_id=u.result_revision_id AND j.state<>'complete') FROM multipart_upload u WHERE logical_upload_id=$1", &[&id])
				.await
				.unwrap()
				.get(0);
			if done {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
}
