use super::support::Fixture;
use s3_hydra::sources::{Descriptor, Native, journal::Journal, probe::Probe};
use serde_json::json;
use uuid::Uuid;
pub fn native(f: &Fixture, bucket: &str) -> Native {
	let trust = &f.config.config.sources.tls_trust_profiles[0];
	Native::new(
		&Descriptor {
			endpoint: trust.endpoint_origin.clone(),
			bucket: bucket.into(),
			region: "local".into(),
			path_style: true,
		},
		"review",
		secrecy::SecretString::from("synthetic-review-secret"),
		Some(&std::fs::read(&trust.ca_cert_path).unwrap()),
	)
	.unwrap()
}
#[test]
fn copy_negative_errors_are_not_semantic_rejection() {
	use s3_hydra::sources::copy_condition_state as classify;
	for (code, state) in [
		(Some("AccessDenied"), "forbidden"),
		(None, "unknown"),
		(Some("InternalError"), "unknown"),
		(Some("NoSuchKey"), "unknown"),
		(Some("PreconditionFailed"), "supported"),
		(Some("NotImplemented"), "unsupported"),
	] {
		assert_eq!(classify(code, false, true), state);
	}
	assert_eq!(classify(None, true, true), "unsupported");
}

#[tokio::test]
async fn pending_cleanup_blocks_patch_and_readiness_and_old_versioning_fact() {
	let f = Fixture::new().await;
	let admin = f.login().await;
	let credential = f
		.call(
			"POST",
			"/credentials",
			json!({"name":"review","keyPair":{"accessKeyId":"review","secretAccessKey":"synthetic-review-secret"}}),
			&admin,
			None,
			None,
		)
		.await;
	let id = Uuid::new_v4();
	let credential_id = Uuid::parse_str(credential.body["id"].as_str().unwrap()).unwrap();
	let c = f.state.pool.get().await.unwrap();
	let origin = &f.config.config.sources.tls_trust_profiles[0].endpoint_origin;
	c.execute("INSERT INTO source_connection(id,label,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,applied_config_generation,applied_credential_generation) VALUES($1,'review',$2,$2,'local-a','local','path',$3,0,0)",&[&id,origin,&credential_id]).await.unwrap();
	drop(c);
	let initial = Journal::start(f.state.pool.clone(), id, 0, 0).await.unwrap();
	let initial_native = native(&f, "local-a");
	let mut initial_probe = Probe {
		native: &initial_native,
		journal: &initial,
		evidence: vec![],
	};
	initial_probe.io_matrix().await.unwrap();
	initial_probe.cleanup().await.unwrap();
	let before = f.call("GET", &format!("/sources/{id}"), json!(null), &admin, None, None).await;
	assert_eq!(before.body["state"], "ready");
	let journal = Journal::start(f.state.pool.clone(), id, 0, 0).await.unwrap();
	let native = native(&f, "local-a");
	let mut probe = Probe {
		native: &native,
		journal: &journal,
		evidence: vec![],
	};
	let key = probe.key().await.unwrap();
	probe.put(&key, b"recover me".to_vec(), None, false).await.unwrap();
	super::local::control("fault", json!({"route":"A","fault":{"kind":"status","method":"DELETE","status":403}})).await;
	assert!(probe.cleanup().await.is_err(), "cleanup failure leaves obligations");
	let state = f.call("GET", &format!("/sources/{id}"), json!(null), &admin, None, None).await;
	assert_ne!(state.body["state"], "ready", "pending cleanup cannot remain ready");
	for body in [json!({"name":"changed"}), json!({"credentialId":credential_id})] {
		let response = f
			.call("PATCH", &format!("/sources/{id}"), body, &admin, before.body["revision"].as_str(), None)
			.await;
		assert_eq!(response.status, 409, "pending obligations preserve recovery generation");
	}
	let response = f
		.call(
			"PATCH",
			&format!("/credentials/{credential_id}"),
			json!({"name":"changed","keyPair":{"accessKeyId":"repaired-review","secretAccessKey":"synthetic-repaired-review-secret"}}),
			&admin,
			credential.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(response.status, 202, "a repaired credential profile must remain available to cleanup");
	journal
		.evidence("GetBucketVersioning", "versioning_disabled", "supported", "configuration_read", "fixture")
		.await
		.unwrap();
	journal
		.evidence("GetBucketVersioning", "versioning_enabled", "supported", "configuration_read", "fixture")
		.await
		.unwrap();
	let c = f.state.pool.get().await.unwrap();
	assert_eq!(
		c.query_one(
			"SELECT count(*) FROM capability_evidence WHERE source_id=$1 AND operation='GetBucketVersioning' AND state='supported'",
			&[&id]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		1
	);
	drop(c);
	let restarted = s3_hydra::management::Management::new(&f.config, f.state.pool.clone()).await.unwrap();
	let recovered = s3_hydra::sources::service::diagnose(&restarted, id, Some(journal.run)).await.unwrap();
	assert_eq!(recovered["cleanup"], "clean");
	assert!(probe.get(&key, None).await.is_err());
	let restored = f.call("GET", &format!("/sources/{id}"), json!(null), &admin, None, None).await;
	assert_eq!(
		restored.body["state"], "candidate",
		"cleanup with repaired credentials does not promote old capability evidence"
	);
	f.stop().await;
}
