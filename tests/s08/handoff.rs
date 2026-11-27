use super::{control::control, data, support::Fixture};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
async fn t08_upload_moves_between_instances_after_hard_kill_and_both_restart() {
	Box::pin(handoff()).await;
}
async fn handoff() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let _ = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	// The direct Hydra listeners are HTTP; use HTTP clients with explicit local
	// credentials for process routing, leaving TLS ingress checks in other cases.
	let clients = (0..2)
		.map(|i| {
			data::client(
				format!("127.0.0.1:{}", manifest["ports"]["hydra"][i]["s3"].as_u64().unwrap()).parse().unwrap(),
				keys["sensitive"]["accessKeyId"].as_str().unwrap(),
				keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
			)
		})
		.collect::<Vec<_>>();
	let key = format!("t08-handoff-{}", Uuid::new_v4());
	let upload = clients[0]
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let first = clients[0]
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(vec![1; 5 * 1048576].into())
		.send()
		.await
		.unwrap();
	for index in [0, 1] {
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	}
	for index in [0, 1] {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	let second = clients[1]
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(2)
		.body(vec![2; 1048576].into())
		.send()
		.await
		.unwrap();
	assert_eq!(control("stop", json!({"index":0,"hard":true})).await, 200);
	let listed = clients[1]
		.list_parts()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.send()
		.await
		.unwrap();
	assert_eq!(listed.parts().len(), 2);
	clients[1]
		.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.multipart_upload(
			CompletedMultipartUpload::builder()
				.parts(CompletedPart::builder().part_number(1).e_tag(first.e_tag().unwrap()).build())
				.parts(CompletedPart::builder().part_number(2).e_tag(second.e_tag().unwrap()).build())
				.build(),
		)
		.send()
		.await
		.unwrap();
	let body = clients[1]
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
	assert_eq!(&body[..5 * 1048576], vec![1; 5 * 1048576]);
	assert_eq!(&body[5 * 1048576..], vec![2; 1048576]);
	assert_eq!(control("restart", json!({"index":0})).await, 200);
	f.stop().await;
}
