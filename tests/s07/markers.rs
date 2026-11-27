use super::{data, support::Fixture, versioned, versions::current_copies};
use aws_sdk_s3::error::ProvideErrorMetadata;

#[tokio::test]
async fn t07_delete_versioned_marker_has_404_current_405_exact_and_native_history() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "marker-history";
	let put = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"before-marker".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, key).await;
	let deleted = sdk.delete_object().bucket(bucket.to_string()).key(key).send().await.unwrap();
	current_copies(&f, bucket, key).await;
	let marker = deleted.version_id().unwrap_or("missing").to_owned();
	let current = sdk.get_object().bucket(bucket.to_string()).key(key).send().await;
	let current_404 = current.as_ref().is_err_and(|e| {
		e.raw_response().is_some_and(|r| {
			r.status().as_u16() == 404 && r.headers().get("x-amz-delete-marker") == Some("true") && r.headers().get("x-amz-version-id") == Some(marker.as_str())
		})
	});
	let exact = sdk.get_object().bucket(bucket.to_string()).key(key).version_id(&marker).send().await;
	let exact_405 = exact.as_ref().is_err_and(|e| {
		e.code() == Some("MethodNotAllowed")
			&& e.raw_response().is_some_and(|r| {
				r.status().as_u16() == 405 && r.headers().get("x-amz-delete-marker") == Some("true") && r.headers().get("last-modified").is_some()
			})
	});
	let old = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(key)
		.version_id(put.version_id().unwrap())
		.send()
		.await
		.unwrap();
	let old_body = old.body.collect().await.unwrap().into_bytes();
	let list = sdk.list_object_versions().bucket(bucket.to_string()).send().await.unwrap();
	let listed = list.delete_markers().len() == 1
		&& list.delete_markers()[0].version_id() == Some(marker.as_str())
		&& list.delete_markers()[0].is_latest() == Some(true)
		&& list.versions().len() == 1
		&& list.versions()[0].is_latest() == Some(false);
	for (id, native) in &sources {
		let native_marker: Option<String> = f.state.pool.get().await.unwrap().query_one(
			"SELECT r.native_version_id FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.source_id=$3",
			&[&bucket,&key.as_bytes(),id]).await.unwrap().get(0);
		let raw = native
			.client
			.list_object_versions()
			.bucket(&native.descriptor.bucket)
			.prefix(key)
			.send()
			.await
			.unwrap();
		assert_eq!(raw.delete_markers().len(), 1);
		assert_eq!(raw.delete_markers()[0].version_id(), native_marker.as_deref());
		assert_eq!(raw.versions().len(), 1);
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(deleted.delete_marker(), Some(true));
	assert_ne!(marker, "missing");
	assert!(current_404, "current marker must carry 404/delete-marker/version headers");
	assert!(exact_405, "exact marker must return 405/delete-marker/Last-Modified");
	assert_eq!(old_body.as_ref(), b"before-marker");
	assert!(listed, "logical LIST must retain payload history and expose its current marker");
}
