use super::{
	control::{control, control_json},
	data,
	support::Fixture,
};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn t08_same_part_generation_waits_for_late_native_receipt_even_after_lease_expiry() {
	Box::pin(part()).await;
}
async fn part() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = data::source(&f, bucket, 0).await;
	let _ = data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-part-race-{}", Uuid::new_v4());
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
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"barrier","barrier":"part-late","method":"PUT","path":format!("/{}/{key}",a.descriptor.bucket),"queryKey":"partNumber"}})
		)
		.await,
		200
	);
	let first = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(b"first".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"part-late"})).await, 200);
	let busy = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(b"replacement".to_vec().into())
		.send()
		.await;
	assert_eq!(busy.unwrap_err().code(), Some("OperationAborted"));
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE multipart_part_write SET lease_until=clock_timestamp()-interval '1 second' WHERE upload_id=$1",
			&[&id],
		)
		.await
		.unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(3), async {
		loop {
			let quarantined: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM multipart_source WHERE upload_id=$1 AND state='quarantined')",
					&[&id],
				)
				.await
				.unwrap()
				.get(0);
			if quarantined {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	})
	.await
	.unwrap();
	let replacement = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(b"replacement".to_vec().into())
		.send()
		.await;
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"part-late"})).await, 200);
	let replacement = replacement.unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(4), async {
		loop {
			let done: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT NOT EXISTS(SELECT 1 FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=$1 AND n.state='dispatched')",
					&[&id],
				)
				.await
				.unwrap()
				.get(0);
			if done {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	})
	.await
	.unwrap();
	let second = replacement;
	assert_ne!(first.e_tag, second.e_tag);
	sdk.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(upload)
		.multipart_upload(
			CompletedMultipartUpload::builder()
				.parts(CompletedPart::builder().part_number(1).e_tag(second.e_tag.unwrap()).build())
				.build(),
		)
		.send()
		.await
		.unwrap();
	assert_eq!(
		sdk.get_object()
			.bucket(bucket.to_string())
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
			.as_ref(),
		b"replacement"
	);
	f.stop().await;
}

#[tokio::test]
async fn t08_unused_completion_grant_cannot_dispatch_after_key_row_is_reused() {
	Box::pin(grant()).await;
}
async fn grant() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-unused-grant-{}", Uuid::new_v4());
	a.client
		.put_object()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.body(b"previous".to_vec().into())
		.send()
		.await
		.unwrap();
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
	let part = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(b"obsolete-grant".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"barrier","barrier":"unused-grant","method":"GET","path":format!("/{}/{key}",a.descriptor.bucket),"queryKey":"uploadId"}})
		)
		.await,
		200
	);
	let (client, target, u) = (sdk.clone(), key.clone(), upload.clone());
	let request = tokio::spawn(async move {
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
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"unused-grant"})).await, 200);
	let before = control_json("stats", json!({"route":"A"})).await;
	let mut db = f.state.pool.get().await.unwrap();
	let tx = db.transaction().await.unwrap();
	let next = Uuid::new_v4();
	// Synthetic persisted state: a newer operation has reused the per-Key row.
	// Ordinary prepare already prevents this while the unused grant is pending.
	tx.execute("INSERT INTO operation(id,bucket_id,key_bytes,key_hash,origin_site,kind,request_digest,state) SELECT $2,bucket_id,key_bytes,key_hash,origin_site,kind,request_digest,'failed' FROM operation WHERE id=(SELECT completion_operation_id FROM multipart_upload WHERE logical_upload_id=$1)",&[&id,&next]).await.unwrap();
	tx.execute(
		"UPDATE object_lease SET operation_id=$2,token=token+1,expires_at=clock_timestamp()-interval '1 second' WHERE bucket_id=$1 AND key_bytes=$3",
		&[&bucket, &next, &key.as_bytes()],
	)
	.await
	.unwrap();
	tx.commit().await.unwrap();
	drop(db);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"unused-grant"})).await, 200);
	let rejected = request.await.unwrap().is_err();
	let after = control_json("stats", json!({"route":"A"})).await;
	let raw = a
		.client
		.get_object()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.send()
		.await
		.unwrap()
		.body
		.collect()
		.await
		.unwrap()
		.into_bytes();
	f.stop().await;
	assert!(rejected, "an unused grant belongs to its original Key operation");
	assert!(before["operations"]["complete"].is_number());
	assert_eq!(before["operations"]["complete"], after["operations"]["complete"]);
	assert_eq!(raw.as_ref(), b"previous");
}
