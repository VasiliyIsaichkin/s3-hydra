use super::{data, support::Fixture, versioned, versions::current_copies};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};

pub(super) async fn limited_key(f: &Fixture, bucket: uuid::Uuid, operations: &[&str]) -> Value {
	let admin = f.login().await;
	let grants = json!([{"bucketId":bucket,"mode":"advanced","operations":operations}]);
	let principal = f
		.call("POST", "/principals", json!({"name":"version-scope","grants":grants}), &admin, None, None)
		.await;
	assert_eq!(principal.status, 201);
	let key = f
		.call(
			"POST",
			"/keys",
			json!({"name":"version-scope-key","principalId":principal.body["id"],"grants":grants}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(key.status, 201);
	key.body
}

#[tokio::test]
async fn t07_version_copy_selects_history_and_returns_logical_source_version() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let first = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key("origin")
		.metadata("from", "first")
		.body(b"old-selected".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, "origin").await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key("origin")
		.metadata("from", "second")
		.body(b"new-current".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, "origin").await;
	let copied = sdk
		.copy_object()
		.bucket(bucket.to_string())
		.key("copy")
		.copy_source(format!("{bucket}/origin?versionId={}", first.version_id().unwrap()))
		.send()
		.await;
	let mut valid = false;
	let code = copied.as_ref().err().and_then(|e| e.code()).map(str::to_owned);
	if let Ok(copied) = copied {
		let got = sdk.get_object().bucket(bucket.to_string()).key("copy").send().await.unwrap();
		let metadata = got.metadata().and_then(|m| m.get("from")).map(String::as_str) == Some("first");
		valid = copied.copy_source_version_id() == first.version_id()
			&& copied.version_id().is_some()
			&& copied.version_id() != first.version_id()
			&& metadata
			&& got.body.collect().await.unwrap().into_bytes().as_ref() == b"old-selected";
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(valid, "Copy must resolve the logical version and preserve its bytes/properties; code={code:?}");
}

#[tokio::test]
async fn t07_version_head_and_copy_require_history_scope() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let full = data::lb_client(&f, &keys, bucket);
	let put = full
		.put_object()
		.bucket(bucket.to_string())
		.key("scoped-origin")
		.body(b"scope".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, "scoped-origin").await;
	let keys = limited_key(&f, bucket, &["head_object", "get_object", "copy_object"]).await;
	let limited = data::lb_client(&f, &keys, bucket);
	assert!(limited.head_object().bucket(bucket.to_string()).key("scoped-origin").send().await.is_ok());
	let head = limited
		.head_object()
		.bucket(bucket.to_string())
		.key("scoped-origin")
		.version_id(put.version_id().unwrap())
		.send()
		.await;
	let head_denied = head.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 403));
	let copied = limited
		.copy_object()
		.bucket(bucket.to_string())
		.key("must-not-exist")
		.copy_source(format!("{bucket}/scoped-origin?versionId={}", put.version_id().unwrap()))
		.send()
		.await;
	let copy_denied = copied.is_err_and(|e| e.code() == Some("AccessDenied"));
	let mut absent = true;
	for (_, native) in &sources {
		absent &= native
			.client
			.head_object()
			.bucket(&native.descriptor.bucket)
			.key("must-not-exist")
			.send()
			.await
			.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404));
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(
		head_denied && copy_denied && absent,
		"history is a separate scope even if HEAD current and Copy destination are allowed"
	);
}
