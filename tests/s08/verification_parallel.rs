use super::{control::control, data, support::Fixture};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn t08_fast_verified_copy_acks_while_first_source_read_is_held() {
	Box::pin(parallel()).await;
}
async fn parallel() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-parallel-verify-{}", Uuid::new_v4());
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let part = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(vec![9; 65536].into())
		.send()
		.await
		.unwrap();
	let id = Uuid::parse_str(&upload).unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(3), async {
		loop {
			let count: i64 = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT count(*) FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=$1 AND n.state='received'",
					&[&id],
				)
				.await
				.unwrap()
				.get(0);
			if count == 2 {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	})
	.await
	.unwrap();
	assert_eq!(control("fault",json!({"route":"A","fault":{"kind":"barrier","barrier":"slow-verified-A","method":"GET","path":format!("/{}/{key}",sources[0].1.descriptor.bucket),"queryKey":"x-id","queryValue":"GetObject"}})).await,200);
	assert_eq!(control("fault",json!({"route":"B","fault":{"kind":"response-barrier","barrier":"second-receipt-B","method":"POST","path":format!("/{}/{key}",sources[1].1.descriptor.bucket),"queryKey":"uploadId"}})).await,200);
	let (client, target, u) = (sdk.clone(), key.clone(), upload.clone());
	let mut task = tokio::spawn(async move {
		client
			.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(target)
			.upload_id(u)
			.multipart_upload(
				CompletedMultipartUpload::builder()
					.parts(CompletedPart::builder().part_number(1).e_tag(part.e_tag.unwrap()).build())
					.build(),
			)
			.send()
			.await
	});
	assert_eq!(control("barrier/wait", json!({"route":"B","barrier":"second-receipt-B"})).await, 200);
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"slow-verified-A"})).await, 200);
	assert_eq!(control("barrier/release", json!({"route":"B","barrier":"second-receipt-B"})).await, 200);
	let early = tokio::time::timeout(std::time::Duration::from_secs(2), &mut task).await;
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"slow-verified-A"})).await, 200);
	let fast = match early {
		Ok(result) => {
			result.unwrap().unwrap();
			true
		}
		Err(_) => {
			task.await.unwrap().unwrap();
			false
		}
	};
	f.stop().await;
	assert!(fast, "a completed and verified B must ACK before the first source A GET barrier is released");
}
