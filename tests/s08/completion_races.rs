use super::{control::control, data, support::Fixture};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn t08_complete_abort_orders_and_two_completes_are_serialized() {
	Box::pin(orders()).await;
}

async fn orders() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, native) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-orders-{}", Uuid::new_v4());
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
		.body(b"complete-race".to_vec().into())
		.send()
		.await
		.unwrap();
	let manifest = CompletedMultipartUpload::builder()
		.parts(CompletedPart::builder().part_number(1).e_tag(part.e_tag.unwrap()).build())
		.build();
	assert_eq!(control("fault",json!({"route":"A","fault":{"kind":"response-barrier","barrier":"complete-committed","method":"POST","path":format!("/{}/{key}",native.descriptor.bucket),"queryKey":"uploadId"}})).await,200);
	let (client, target, id, m) = (sdk.clone(), key.clone(), upload.clone(), manifest.clone());
	let first = tokio::spawn(async move {
		client
			.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(target)
			.upload_id(id)
			.multipart_upload(m)
			.send()
			.await
	});
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"complete-committed"})).await, 200);
	let concurrent = sdk
		.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.multipart_upload(manifest.clone())
		.send()
		.await;
	let abort = sdk
		.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.send()
		.await;
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"complete-committed"})).await, 200);
	let completed = first.await.unwrap().unwrap();
	assert_eq!(concurrent.unwrap_err().code(), Some("OperationAborted"));
	assert_eq!(abort.unwrap_err().code(), Some("OperationAborted"));
	let repeated = sdk
		.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.multipart_upload(manifest.clone())
		.send()
		.await
		.unwrap();
	assert_eq!(repeated.e_tag, completed.e_tag);
	let second = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&second)
		.send()
		.await
		.unwrap();
	let after = sdk
		.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(second)
		.multipart_upload(manifest)
		.send()
		.await
		.unwrap_err();
	assert_eq!(after.code(), Some("NoSuchUpload"));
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
		b"complete-race"
	);
	f.stop().await;
}

#[tokio::test]
async fn t08_expired_verifier_cannot_finalize_after_token_takeover() {
	Box::pin(stale()).await;
}
async fn stale() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, native) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-stale-verifier-{}", Uuid::new_v4());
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
		.body(b"verify-token".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
		json!({"route":"A","fault":{"kind":"barrier","barrier":"verify-token","method":"GET","path":format!("/{}/{key}",native.descriptor.bucket),"queryKey":"x-id","queryValue":"GetObject"}})
		)
		.await,
		200
	);
	let (client, target, id) = (sdk.clone(), key.clone(), upload.clone());
	let request = tokio::spawn(async move {
		client
			.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(target)
			.upload_id(id)
			.multipart_upload(
				CompletedMultipartUpload::builder()
					.parts(CompletedPart::builder().part_number(1).e_tag(part.e_tag.unwrap()).build())
					.build(),
			)
			.send()
			.await
	});
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"verify-token"})).await, 200);
	let id = Uuid::parse_str(&upload).unwrap();
	let db = f.state.pool.get().await.unwrap();
	// Deterministic fixture models a new durable owner after lease expiration.
	let attempt:Uuid=db.query_one("UPDATE mutation_attempt SET verify_owner=$2,verify_token=verify_token+1,verify_until=clock_timestamp()+interval '30 seconds' WHERE operation_id=(SELECT completion_operation_id FROM multipart_upload WHERE logical_upload_id=$1) AND request_phase='publish_dispatched' RETURNING id",&[&id,&Uuid::new_v4()]).await.unwrap().get(0);
	drop(db);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"verify-token"})).await, 200);
	assert!(request.await.unwrap().is_err());
	let db = f.state.pool.get().await.unwrap();
	let row = db
		.query_one("SELECT request_phase,verification_state FROM mutation_attempt WHERE id=$1", &[&attempt])
		.await
		.unwrap();
	assert_eq!(row.get::<_, String>(0), "publish_dispatched");
	assert_ne!(row.get::<_, String>(1), "verified");
	db.execute(
		"UPDATE mutation_attempt SET verify_until=clock_timestamp(),verify_after=clock_timestamp() WHERE id=$1",
		&[&attempt],
	)
	.await
	.unwrap();
	// Verification ownership and the per-Key logical operation use separate leases.
	db.execute("UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id=(SELECT completion_operation_id FROM multipart_upload WHERE logical_upload_id=$1)",&[&id]).await.unwrap();
	drop(db);
	tokio::time::timeout(std::time::Duration::from_secs(8), async {
		loop {
			let done: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT state='completed' FROM multipart_upload WHERE logical_upload_id=$1", &[&id])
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
	f.stop().await;
}
