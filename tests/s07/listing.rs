use super::{data, support::Fixture, versioned, versions::current_copies};

#[tokio::test]
async fn t07_version_listing_paginates_with_key_and_version_markers() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let mut ids = Vec::new();
	for (key, value) in [("a", "a1"), ("a", "a2"), ("a", "a3"), ("b", "b1"), ("dir/x", "x"), ("dir/y", "y")] {
		let put = sdk
			.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.body(value.as_bytes().to_vec().into())
			.send()
			.await
			.unwrap();
		ids.push(put.version_id().unwrap().to_owned());
		current_copies(&f, bucket, key).await;
	}
	let first = sdk.list_object_versions().bucket(bucket.to_string()).max_keys(2).send().await;
	let mut valid = false;
	let mut diagnostic = first
		.as_ref()
		.err()
		.and_then(aws_sdk_s3::error::ProvideErrorMetadata::code)
		.unwrap_or("response")
		.to_owned();
	if let Ok(first) = first {
		let second = sdk
			.list_object_versions()
			.bucket(bucket.to_string())
			.max_keys(2)
			.set_key_marker(first.next_key_marker().map(str::to_owned))
			.set_version_id_marker(first.next_version_id_marker().map(str::to_owned))
			.send()
			.await
			.unwrap();
		let grouped = sdk
			.list_object_versions()
			.bucket(bucket.to_string())
			.delimiter("/")
			.key_marker("b")
			.max_keys(1)
			.send()
			.await
			.unwrap();
		diagnostic = format!("first={first:?};second={second:?};grouped={grouped:?}");
		valid = first.versions().len() == 2
			&& first.versions()[0].version_id() == Some(ids[2].as_str())
			&& first.versions()[0].is_latest() == Some(true)
			&& first.versions()[1].version_id() == Some(ids[1].as_str())
			&& first.versions()[1].is_latest() == Some(false)
			&& first.is_truncated() == Some(true)
			&& first.next_key_marker() == Some("a")
			&& first.next_version_id_marker() == Some(ids[1].as_str())
			&& second.versions().len() == 2
			&& second.versions()[0].version_id() == Some(ids[0].as_str())
			&& second.versions()[1].key() == Some("b")
			&& second.versions()[1].version_id() == Some(ids[3].as_str())
			&& grouped.common_prefixes().len() == 1
			&& grouped.common_prefixes()[0].prefix() == Some("dir/")
			&& grouped.versions().is_empty()
			&& grouped.is_truncated() == Some(false);
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(
		valid,
		"logical versions must be ordered per Key and resume after the exact version, including delimiter groups: {diagnostic}"
	);
}
