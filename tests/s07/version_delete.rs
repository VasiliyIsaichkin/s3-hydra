use super::{data, support::Fixture, versioned, versions::current_copies};
use aws_sdk_s3::{Client, error::ProvideErrorMetadata};

async fn put(sdk: &Client, bucket: uuid::Uuid, value: &[u8]) -> String {
	sdk.put_object()
		.bucket(bucket.to_string())
		.key("exact-delete")
		.body(value.to_vec().into())
		.send()
		.await
		.unwrap()
		.version_id
		.unwrap()
}
async fn body(sdk: &Client, bucket: uuid::Uuid) -> (Vec<u8>, Option<aws_sdk_s3::primitives::DateTime>) {
	let got = sdk.get_object().bucket(bucket.to_string()).key("exact-delete").send().await.unwrap();
	let modified = got.last_modified;
	(got.body.collect().await.unwrap().into_bytes().to_vec(), modified)
}

#[tokio::test]
async fn t07_delete_exact_version_and_marker_preserves_selection_and_original_time() {
	Box::pin(exact_deletion()).await;
}

async fn exact_deletion() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let v1 = put(&sdk, bucket, b"first").await;
	current_copies(&f, bucket, "exact-delete").await;
	let v2 = put(&sdk, bucket, b"second").await;
	current_copies(&f, bucket, "exact-delete").await;
	let original = body(&sdk, bucket).await;
	let removed = sdk.delete_object().bucket(bucket.to_string()).key("exact-delete").version_id(&v1).send().await;
	if removed.is_err() {
		let code = removed.err().and_then(|e| e.code().map(str::to_owned));
		versioned::cleanup(&sources).await;
		f.stop().await;
		panic!("exact version deletion must use its native mappings; actual code={code:?}");
	}
	let deleted_v1 = removed.unwrap().version_id;
	let absent = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key("exact-delete")
		.version_id(&v1)
		.send()
		.await
		.unwrap_err();
	let absent_code = absent.code().map(str::to_owned);
	assert_eq!(body(&sdk, bucket).await, original);
	versioned::settled(&f, bucket).await;
	let marker = sdk
		.delete_object()
		.bucket(bucket.to_string())
		.key("exact-delete")
		.send()
		.await
		.unwrap()
		.version_id
		.unwrap();
	current_copies(&f, bucket, "exact-delete").await;
	let removed_marker = sdk
		.delete_object()
		.bucket(bucket.to_string())
		.key("exact-delete")
		.version_id(&marker)
		.send()
		.await
		.unwrap();
	let selected = body(&sdk, bucket).await;
	versioned::settled(&f, bucket).await;
	let (different_selection, head_version): (bool, uuid::Uuid) = {
		let row = f.state.pool.get().await.unwrap().query_one(
			"SELECT h.selection_revision_id<>h.head_revision_id,r.logical_version_id FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2",
			&[&bucket,&b"exact-delete".as_slice()]).await.unwrap();
		(row.get(0), row.get(1))
	};
	let last = sdk
		.delete_object()
		.bucket(bucket.to_string())
		.key("exact-delete")
		.version_id(&v2)
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let repeat = sdk
		.delete_object()
		.bucket(bucket.to_string())
		.key("exact-delete")
		.version_id(&v2)
		.send()
		.await
		.unwrap();
	let list = sdk.list_object_versions().bucket(bucket.to_string()).send().await.unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(8), async {
		loop {
			let n: i64 = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT count(*) FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND j.state<>'complete'",
					&[&bucket],
				)
				.await
				.unwrap()
				.get(0);
			if n == 0 {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	for (source_id, native) in &sources {
		let raw = native
			.client
			.list_object_versions()
			.bucket(&native.descriptor.bucket)
			.prefix("exact-delete")
			.send()
			.await
			.unwrap();
		assert!(
			raw.versions().is_empty(),
			"all payload materializations of the removed logical versions must be deleted"
		);
		for marker in raw.delete_markers() {
			let known: bool = f.state.pool.get().await.unwrap().query_one(
				"SELECT EXISTS(SELECT 1 FROM native_version_alias a JOIN object_revision r ON r.id=a.revision_id WHERE a.source_id=$1 AND r.bucket_id=$2 AND r.key_bytes=$3 AND a.native_version_id=$4 AND a.state='verified')",
				&[source_id,&bucket,&b"exact-delete".as_slice(),&marker.version_id()],
			).await.unwrap().get(0);
			assert!(known, "a native selection marker must have durable identity; it is not a new logical version");
		}
		assert!(
			native
				.client
				.head_object()
				.bucket(&native.descriptor.bucket)
				.key("exact-delete")
				.send()
				.await
				.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404))
		);
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(deleted_v1.as_deref(), Some(v1.as_str()));
	assert_eq!(absent_code.as_deref(), Some("NoSuchVersion"));
	assert_eq!(selected, original, "deleting a marker restores the same payload and its original LastModified");
	assert_eq!(removed_marker.delete_marker(), Some(true));
	assert_eq!(head_version.to_string(), v2);
	assert!(
		different_selection,
		"selection change must be recorded separately from the selected immutable version"
	);
	assert_eq!(last.version_id(), repeat.version_id());
	assert!(list.versions().is_empty() && list.delete_markers().is_empty());
}
