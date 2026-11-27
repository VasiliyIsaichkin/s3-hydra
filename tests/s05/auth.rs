pub use super::data::{client, own_key};
use super::support::Fixture;
use serde_json::{Value, json};

#[tokio::test]
async fn t05_auth_signed_namespace_and_grant_enforcement() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let other = fixture.bucket().await;
	let key = own_key(&fixture, bucket, "read_only").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let result = sdk.list_buckets().send().await;
	assert!(result.is_ok(), "T05-AUTH: signed ListBuckets must return permitted logical buckets");
	let list = result.unwrap();
	assert_eq!(list.buckets().len(), 1);
	assert_eq!(list.buckets()[0].name(), Some(bucket.to_string().as_str()));
	assert!(sdk.head_bucket().bucket(bucket.to_string()).send().await.is_ok());
	let denied = sdk.head_bucket().bucket(other.to_string()).send().await;
	assert!(denied.is_err(), "bucket grant must be enforced");
	let bad = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		"deliberately-wrong-synthetic-secret",
	);
	assert!(bad.list_buckets().send().await.is_err(), "wrong signature cannot pass");
	let denied = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key("forbidden")
		.body(Vec::new().into())
		.send()
		.await;
	assert!(denied.is_err(), "read-only S3 key cannot PUT");
	use aws_sdk_s3::error::ProvideErrorMetadata;
	assert_eq!(denied.err().unwrap().as_service_error().and_then(|e| e.code()), Some("AccessDenied"));
	let admin = fixture.login().await;
	let result = fixture
		.call(
			"DELETE",
			&format!("/keys/{}", key["key"]["id"].as_str().unwrap()),
			Value::Null,
			&admin,
			key["key"]["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(result.status, 204);
	assert!(sdk.list_buckets().send().await.is_err(), "revocation applies at next request");
	fixture.stop().await;
}

#[tokio::test]
async fn t05_auth_modes_provider_alias_and_expiry_use_actual_ingress() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let own = own_key(&fixture, bucket, "read_only").await;
	let admin = fixture.login().await;
	let principal = fixture
		.call(
			"POST",
			"/principals",
			json!({"name":"alias-principal","grants":[{"bucketId":bucket,"mode":"simple","access":"read_only"}]}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(principal.status, 201);
	let access = format!("provider-{}", uuid::Uuid::new_v4());
	let secret = "synthetic-ingress-provider-secret";
	let imported = fixture
		.call(
			"POST",
			"/credentials",
			json!({"name":"alias","keyPair":{"accessKeyId":access,"secretAccessKey":secret},"clientPrincipalId":principal.body["id"]}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(imported.status, 201);
	let provider = client(fixture.config.config.listeners.s3, &access, secret);
	let own_client = client(
		fixture.config.config.listeners.s3,
		own["sensitive"]["accessKeyId"].as_str().unwrap(),
		own["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	for (mode, own_ok, provider_ok) in [("own_only", true, false), ("both", true, true), ("provider_only", false, true)] {
		let settings = fixture.call("GET", "/settings", Value::Null, &admin, None, None).await;
		fixture
			.expect(
				"PATCH",
				"/settings",
				json!({"clientAuthMode":mode}),
				&admin,
				settings.body["revision"].as_str(),
				200,
			)
			.await;
		assert_eq!(own_client.head_bucket().bucket(bucket.to_string()).send().await.is_ok(), own_ok);
		assert_eq!(provider.head_bucket().bucket(bucket.to_string()).send().await.is_ok(), provider_ok);
	}
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE key_material SET expires_at=clock_timestamp()-interval '1 second' WHERE access_key_id=$1",
			&[&access],
		)
		.await
		.unwrap();
	assert!(provider.head_bucket().bucket(bucket.to_string()).send().await.is_err());
	fixture.stop().await;
}
