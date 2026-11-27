use super::{
	auth::{client, own_key},
	publish::source,
	support::Fixture,
};
use uuid::Uuid;

#[tokio::test]
async fn t05_catalog_key_shapes_are_preserved_or_rejected_without_alias() {
	use aws_sdk_s3::error::ProvideErrorMetadata;
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let keys = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		keys["sensitive"]["accessKeyId"].as_str().unwrap(),
		keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let maximum = "k".repeat(1024 - 41);
	for suffix in ["raw//leaf", "raw/../leaf", "space +%2F/я", maximum.as_str()] {
		let object = format!("s05-{}/{suffix}", Uuid::new_v4());
		let control = native
			.client
			.put_object()
			.bucket(&native.descriptor.bucket)
			.key(&object)
			.body(b"native-control".to_vec().into())
			.send()
			.await;
		match control {
			Ok(_) => {
				sdk.put_object()
					.bucket(bucket.to_string())
					.key(&object)
					.body(b"exact-as-is".to_vec().into())
					.send()
					.await
					.unwrap();
				let raw = native.client.get_object().bucket(&native.descriptor.bucket).key(&object).send().await.unwrap();
				assert_eq!(raw.body.collect().await.unwrap().into_bytes().as_ref(), b"exact-as-is");
				native
					.client
					.delete_object()
					.bucket(&native.descriptor.bucket)
					.key(&object)
					.send()
					.await
					.unwrap();
			}
			Err(error) => {
				assert!(
					matches!(
						error.as_service_error().and_then(|e| e.code()),
						Some("XMinioInvalidResourceName" | "XMinioInvalidObjectName")
					),
					"unexpected native fixture failure"
				);
				assert!(
					sdk.put_object()
						.bucket(bucket.to_string())
						.key(&object)
						.body(b"must-not-alias".to_vec().into())
						.send()
						.await
						.is_err()
				);
				let live: bool = fixture
					.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT EXISTS(SELECT 1 FROM object_head WHERE bucket_id=$1 AND key_bytes=$2)",
						&[&bucket, &object.as_bytes()],
					)
					.await
					.unwrap()
					.get(0);
				assert!(!live);
				println!("native Key shape rejected; Hydra did not ACK or create a logical alias");
			}
		}
	}
	fixture.stop().await;
}

#[tokio::test]
async fn t05_catalog_initial_inventory_is_service_owned_and_list_is_logical() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (id, native) = source(&fixture, bucket, 0).await;
	let prefix = format!("s05-{}", Uuid::new_v4());
	let keys = [format!("{prefix} space+%/я"), format!("{prefix}/nested/two"), format!("{prefix}/leaf")];
	for (i, key) in keys.iter().enumerate() {
		native
			.client
			.put_object()
			.bucket(&native.descriptor.bucket)
			.key(key)
			.body(format!("inventory-{i}").into_bytes().into())
			.send()
			.await
			.unwrap();
	}
	let db = fixture.state.pool.get().await.unwrap();
	db.execute("UPDATE bucket_source SET applied_state='initializing' WHERE source_id=$1", &[&id])
		.await
		.unwrap();
	db.execute(
		"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_attach','running')",
		&[&Uuid::new_v4(), &id, &bucket],
	)
	.await
	.unwrap();
	drop(db);
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let complete = tokio::time::timeout(std::time::Duration::from_secs(20), async {
		loop {
			let db = fixture.state.pool.get().await.unwrap();
			let done: bool = db
				.query_one("SELECT inventory_complete FROM virtual_bucket WHERE id=$1", &[&bucket])
				.await
				.unwrap()
				.get(0);
			if done {
				break;
			}
			drop(db);
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	})
	.await;
	assert!(complete.is_ok(), "T05-CATALOG: service must finish its durable initial inventory");
	let first = sdk
		.list_objects_v2()
		.bucket(bucket.to_string())
		.prefix(&prefix)
		.max_keys(1)
		.send()
		.await
		.unwrap();
	assert_eq!(first.contents().len(), 1);
	assert_eq!(first.is_truncated(), Some(true));
	let token = first.next_continuation_token().unwrap();
	let second = sdk
		.list_objects_v2()
		.bucket(bucket.to_string())
		.prefix(&prefix)
		.max_keys(100)
		.continuation_token(token)
		.send()
		.await
		.unwrap();
	let mut found: Vec<_> = first.contents().iter().chain(second.contents()).map(|o| o.key().unwrap().to_owned()).collect();
	found.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
	let mut expected = keys.to_vec();
	expected.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
	assert_eq!(found, expected);
	let mut forged = token.as_bytes().to_vec();
	forged[5] = if forged[5] == b'A' { b'B' } else { b'A' };
	assert!(
		sdk.list_objects_v2()
			.bucket(bucket.to_string())
			.prefix(&prefix)
			.continuation_token(String::from_utf8(forged).unwrap())
			.send()
			.await
			.is_err()
	);
	assert!(
		sdk.list_objects_v2()
			.bucket(bucket.to_string())
			.prefix("different-filter")
			.continuation_token(token)
			.send()
			.await
			.is_err(),
		"cursor is bound to list filters"
	);
	let delimited = sdk
		.list_objects_v2()
		.bucket(bucket.to_string())
		.prefix(&prefix)
		.delimiter("/")
		.send()
		.await
		.unwrap();
	assert_eq!(delimited.common_prefixes().len(), 2);
	let first_prefix = sdk
		.list_objects()
		.bucket(bucket.to_string())
		.prefix(&prefix)
		.delimiter("/")
		.max_keys(1)
		.send()
		.await
		.unwrap();
	let marker = first_prefix.next_marker().unwrap();
	let remaining = sdk
		.list_objects()
		.bucket(bucket.to_string())
		.prefix(&prefix)
		.delimiter("/")
		.marker(marker)
		.send()
		.await
		.unwrap();
	assert!(
		remaining.common_prefixes().iter().all(|p| p.prefix() != Some(marker)),
		"common prefix at marker must not repeat"
	);
	for (i, key) in keys.iter().enumerate() {
		let got = sdk.get_object().bucket(bucket.to_string()).key(key).send().await.unwrap();
		assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), format!("inventory-{i}").as_bytes());
		native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
	}
	fixture.stop().await;
}
