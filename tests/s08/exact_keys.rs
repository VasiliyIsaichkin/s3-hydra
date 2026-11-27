use super::{data, support::Fixture};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use uuid::Uuid;

#[tokio::test]
async fn t08_multipart_keeps_exact_keys_and_exposes_native_name_limitations() {
	Box::pin(exact()).await;
}
async fn exact() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, native) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let mut matrix = Vec::new();
	for suffix in ["raw//leaf", "raw/../leaf", "space +%2F/я"] {
		let key = format!("t08-{}-{suffix}", Uuid::new_v4());
		let control = native.client.create_multipart_upload().bucket(&native.descriptor.bucket).key(&key).send().await;
		let native_rejected = control.as_ref().err().is_some_and(|e| {
			matches!(e.code(), Some("XMinioInvalidObjectName" | "XMinioInvalidResourceName")) && e.raw_response().is_some_and(|r| r.status().as_u16() == 400)
		});
		let control_code = control.as_ref().err().and_then(|e| e.code()).map(str::to_owned);
		if let Ok(created) = control {
			println!("native exact suffix={suffix:?},returned_key_exact={}", created.key() == Some(key.as_str()));
			native
				.client
				.abort_multipart_upload()
				.bucket(&native.descriptor.bucket)
				.key(&key)
				.upload_id(created.upload_id.unwrap())
				.send()
				.await
				.unwrap();
		}
		let created = sdk.create_multipart_upload().bucket(bucket.to_string()).key(&key).send().await;
		println!("native rejected={native_rejected},suffix={suffix:?}");
		if native_rejected {
			assert!(created.is_err(), "a rejected physical Key must never become a renamed successful object");
			let exact: Vec<u8> = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT key_bytes FROM multipart_upload WHERE bucket_id=$1 AND key_bytes=$2",
					&[&bucket, &key.as_bytes()],
				)
				.await
				.unwrap()
				.get(0);
			assert_eq!(exact, key.as_bytes());
			matrix.push(serde_json::json!({"suffix":suffix,"state":"native_unsupported","nativeCode":control_code,"hydraAck":false,"keyBytesPreserved":true}));
			continue;
		}
		if created.is_err() {
			let rows = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query(
					"SELECT s.state,s.last_error FROM multipart_source s JOIN multipart_upload u ON u.logical_upload_id=s.upload_id WHERE u.bucket_id=$1 AND u.key_bytes=$2",
					&[&bucket, &key.as_bytes()],
				)
				.await
				.unwrap();
			panic!(
				"Create for exact suffix {suffix:?}: control={control_code:?}; native states {:?}",
				rows.iter().map(|r| (r.get::<_, String>(0), r.get::<_, Option<String>>(1))).collect::<Vec<_>>()
			);
		}
		let upload = created.unwrap().upload_id.unwrap();
		let part = sdk
			.upload_part()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.part_number(1)
			.body(b"exact-multipart-key".to_vec().into())
			.send()
			.await
			.unwrap();
		sdk.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.multipart_upload(
				CompletedMultipartUpload::builder()
					.parts(CompletedPart::builder().part_number(1).e_tag(part.e_tag().unwrap()).build())
					.build(),
			)
			.send()
			.await
			.unwrap();
		let raw = native
			.client
			.get_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes();
		assert_eq!(raw.as_ref(), b"exact-multipart-key");
		matrix.push(serde_json::json!({"suffix":suffix,"state":"supported","keyBytesPreserved":true}));
	}
	let run: serde_json::Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	std::fs::write(
		std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
			.join(".local/results")
			.join(run["runId"].as_str().unwrap())
			.join("p08-exact-keys.json"),
		serde_json::to_vec_pretty(&matrix).unwrap(),
	)
	.unwrap();
	f.stop().await;
}
