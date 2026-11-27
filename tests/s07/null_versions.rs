use super::{data, support::Fixture, versioned, versions::current_copies};

#[tokio::test]
async fn t07_version_suspended_null_replacement_preserves_enabled_history() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "suspended-key";
	let first = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"enabled".to_vec().into())
		.send()
		.await
		.unwrap();
	let original = first.version_id().unwrap().to_owned();
	current_copies(&f, bucket, key).await;
	Box::pin(versioned::suspend(&f, bucket, &sources)).await;
	let first_null = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"null-first".to_vec().into())
		.send()
		.await;
	if first_null.is_err() {
		let rows = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query(
				r#"SELECT jsonb_build_object(
		 'policy',o.policy_context,'state',o.state,'phase',m.request_phase,'receipt',m.native_result)
		 FROM operation o LEFT JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2"#,
				&[&bucket, &key.as_bytes()],
			)
			.await
			.unwrap();
		let receipts: Vec<serde_json::Value> = rows.iter().map(|r| r.get(0)).collect();
		versioned::cleanup(&sources).await;
		f.stop().await;
		panic!("first suspended PUT failed; safe local receipt diagnostics={receipts:?}");
	}
	let a = first_null.unwrap();
	current_copies(&f, bucket, key).await;
	let b = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"null-second".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, key).await;
	let null = sdk.get_object().bucket(bucket.to_string()).key(key).version_id("null").send().await;
	let null_body = match null {
		Ok(v) => Some(v.body.collect().await.unwrap().into_bytes()),
		Err(_) => None,
	};
	let old = sdk.get_object().bucket(bucket.to_string()).key(key).version_id(&original).send().await.unwrap();
	let old_body = old.body.collect().await.unwrap().into_bytes();
	let list = sdk.list_object_versions().bucket(bucket.to_string()).send().await;
	let entries = list.as_ref().ok().map(|v| {
		v.versions()
			.iter()
			.map(|v| (v.version_id().unwrap().to_owned(), v.is_latest()))
			.collect::<Vec<_>>()
	});
	let mode = sdk.get_bucket_versioning().bucket(bucket.to_string()).send().await;
	let suspended = mode.as_ref().ok().and_then(|v| v.status()).is_some_and(|v| v.as_str() == "Suspended");
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(a.version_id(), Some("null"));
	assert_eq!(b.version_id(), Some("null"));
	assert_eq!(null_body.as_deref(), Some(b"null-second".as_slice()));
	assert_eq!(old_body.as_ref(), b"enabled");
	assert_eq!(entries, Some(vec![("null".to_owned(), Some(true)), (original, Some(false))]));
	assert!(suspended, "requested off after enabled must report effective Suspended");
}

#[tokio::test]
async fn t07_version_never_enabled_exact_null_reads_current_without_claiming_history() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t07-never-null-{}", uuid::Uuid::new_v4());
	let put = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"never-enabled".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, &key).await;
	let got = sdk.get_object().bucket(bucket.to_string()).key(&key).version_id("null").send().await;
	let body = match got {
		Ok(v) => Some(v.body.collect().await.unwrap().into_bytes()),
		Err(_) => None,
	};
	for (_, native) in sources {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
	assert!(put.version_id().is_none());
	assert_eq!(body.as_deref(), Some(b"never-enabled".as_slice()));
}
