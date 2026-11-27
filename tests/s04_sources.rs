use s3_hydra::sources::{Descriptor, Native};
use secrecy::SecretString;
#[path = "s03/support.rs"]
#[allow(dead_code)]
mod support;
use serde_json::json;
#[test]
fn range_oracle_requires_actual_http_416_independent_of_xml_error_code() {
	use s3_hydra::sources::probe::unsatisfiable_range_status;
	assert!(unsatisfiable_range_status(Some(416)));
	for status in [None, Some(200), Some(206), Some(400), Some(403), Some(404), Some(500)] {
		assert!(!unsatisfiable_range_status(status));
	}
}
#[test]
fn tls_and_identity_are_explicit_without_ambient_credentials() {
	assert!(
		!s3_hydra::sources::probe::lock_configuration_safe(None),
		"200 without configuration is not evidence of safety"
	);
	assert!(s3_hydra::sources::probe::lock_configuration_safe(Some(
		&aws_sdk_s3::types::ObjectLockConfiguration::builder().build()
	)));
	let mut d = Descriptor {
		endpoint: "http://localhost".into(),
		bucket: "test".into(),
		region: "local".into(),
		path_style: true,
	};
	assert!(Native::new(&d, "synthetic", SecretString::from("synthetic"), None).is_err());
	d.endpoint = "https://localhost?secret=not-allowed".into();
	assert!(Native::new(&d, "synthetic", SecretString::from("synthetic"), None).is_err());
	d.endpoint = "https://localhost".into();
	assert!(Native::new(&d, "synthetic", SecretString::from("synthetic"), None).is_ok());
}
#[tokio::test]
async fn canonical_source_encrypted_credential_generation_and_native_fixture() {
	let f = support::Fixture::new().await;
	let admin = f.login().await;
	let credential = f
		.call(
			"POST",
			"/credentials",
			json!({"name":"fixture","keyPair":{"accessKeyId":"synthetic-s04","secretAccessKey":"synthetic-secret"}}),
			&admin,
			None,
			None,
		)
		.await;
	let endpoint = &f.config.config.sources.tls_trust_profiles[0].endpoint_origin;
	let source = f
		.call(
			"POST",
			"/sources",
			json!({"name":"fixture","endpoint":endpoint,"bucketName":"local-a","region":"local","addressingStyle":"path","credentialId":credential.body["id"]}),
			&admin,
			None,
			None,
		)
		.await;
	assert!(!source.body.to_string().contains("credentialId"));
	assert_eq!(source.status, 202);
	let id = uuid::Uuid::parse_str(source.body["targets"][0]["resourceId"].as_str().unwrap()).unwrap();
	let operation = uuid::Uuid::parse_str(source.body["id"].as_str().unwrap()).unwrap();
	let result = loop {
		let c = f.state.pool.get().await.unwrap();
		let row = c.query_one("SELECT report FROM source_operation WHERE id=$1", &[&operation]).await.unwrap();
		if let Some(report) = row.get::<_, Option<serde_json::Value>>(0) {
			break report;
		}
		drop(c);
		tokio::time::sleep(std::time::Duration::from_millis(10)).await;
	};
	let source = f.call("GET", &format!("/sources/{id}"), serde_json::Value::Null, &admin, None, None).await;
	println!("{result}");
	assert_eq!(result["cleanup"], "clean");
	assert_eq!(result["status"], "FAIL");
	assert_eq!(result["matrixError"]["code"], "InvalidRequest");
	let c = f.state.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM probe_intent", &[]).await.unwrap().get::<_, i64>(0),
		0,
		"unknown protection must send zero mutations"
	);
	drop(c);
	local::controls(&f, id).await;
	let bucket = f
		.call(
			"POST",
			"/buckets",
			json!({"name":"s04-bucket","displayName":"P04","policy":{"conflictMode":"primary_site"}}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(bucket.status, 201);
	let attach = f
		.call(
			"POST",
			&format!("/buckets/{}/sources", bucket.body["id"].as_str().unwrap()),
			json!({"sourceId":id,"readPriority":0}),
			&admin,
			bucket.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(attach.status, 202, "{:?}", attach.body);
	let db = f.state.pool.get().await.unwrap();
	assert_eq!(
		db.query_one("SELECT applied_state FROM bucket_source WHERE source_id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, String>(0),
		"initializing"
	);
	let other = uuid::Uuid::new_v4();
	db.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,$2)", &[&other, &other.to_string()])
		.await
		.unwrap();
	assert!(
		db.execute(
			"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state) VALUES($1,$2,$3,'initializing')",
			&[&uuid::Uuid::new_v4(), &other, &id]
		)
		.await
		.is_err()
	);
	drop(db);
	f.expect(
		"PATCH",
		&format!("/sources/{id}"),
		json!({"bucketName":"other"}),
		&admin,
		source.body["revision"].as_str(),
		409,
	)
	.await;
	f.stop().await;
}
#[path = "s04/final_fix.rs"]
mod final_fix;
#[path = "s04/local.rs"]
mod local;
#[path = "s04/recovery.rs"]
mod recovery;
#[path = "s04/review.rs"]
mod review;
