use super::support::Fixture;
use aws_sdk_s3::{
	Client,
	config::{Credentials, Region, retry::RetryConfig},
};
use s3_hydra::sources::{Descriptor, Native};
use secrecy::SecretString;
use serde_json::{Value, json};
use uuid::Uuid;

/// Model a fully recovered source between independent fault scenarios. This
/// changes only disposable fixture state; production cooldown is not bypassed.
pub async fn restore_source_after_fault(f: &Fixture, source: Uuid) {
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE source_backpressure SET epoch=epoch+1,strikes=0,retry_at=clock_timestamp(),next_dispatch_at=clock_timestamp() WHERE source_id=$1",
			&[&source],
		)
		.await
		.unwrap();
}

pub fn lb_client(fixture: &Fixture, keys: &Value, bucket: Uuid) -> Client {
	let manifest: Value = serde_json::from_str(&std::fs::read_to_string(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	Native::new(
		&Descriptor {
			endpoint: format!("https://localhost:{}", manifest["ports"]["s3Lb"].as_u64().unwrap()),
			bucket: bucket.to_string(),
			region: "us-east-1".into(),
			path_style: true,
		},
		keys["sensitive"]["accessKeyId"].as_str().unwrap(),
		SecretString::from(keys["sensitive"]["secretAccessKey"].as_str().unwrap()),
		Some(&fixture.state.source_trust[0].1),
	)
	.unwrap()
	.client
}

pub fn client(address: std::net::SocketAddr, access: &str, secret: &str) -> Client {
	Client::from_conf(
		aws_sdk_s3::Config::builder()
			.behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
			.endpoint_url(format!("http://{address}"))
			.region(Region::new("us-east-1"))
			.credentials_provider(Credentials::new(access, secret, None, None, "local-test"))
			.force_path_style(true)
			.retry_config(RetryConfig::standard().with_max_attempts(1))
			.build(),
	)
}

pub async fn own_key(fixture: &Fixture, bucket: uuid::Uuid, access: &str) -> Value {
	let admin = fixture.login().await;
	let grants = json!([{"bucketId":bucket,"mode":"simple","access":access}]);
	let principal = fixture
		.call("POST", "/principals", json!({"name":"s05-client","grants":grants}), &admin, None, None)
		.await;
	assert_eq!(principal.status, 201);
	let result = fixture
		.call(
			"POST",
			"/keys",
			json!({"name":"s05-key","principalId":principal.body["id"],"grants":grants}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(result.status, 201);
	result.body
}

pub async fn source(fixture: &Fixture, bucket: Uuid, route: usize) -> (Uuid, Native) {
	source_at(fixture, bucket, route, None).await
}

pub async fn source_at(fixture: &Fixture, bucket: Uuid, route: usize, target: Option<&str>) -> (Uuid, Native) {
	let manifest: Value = serde_json::from_str(&std::fs::read_to_string(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let endpoint = manifest["sources"][route]["origin"].as_str().unwrap();
	assert_eq!(url::Url::parse(endpoint).unwrap().host_str(), Some("localhost"));
	let physical = target.unwrap_or_else(|| manifest["sources"][route]["bucket"].as_str().unwrap());
	if target.is_some() {
		let directory = std::path::PathBuf::from(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap())
			.parent()
			.unwrap()
			.to_owned();
		let owned: Value = serde_json::from_slice(&std::fs::read(directory.join("owned-version-buckets.json")).unwrap()).unwrap();
		assert_eq!(owned["runId"], manifest["runId"]);
		assert!(
			owned["buckets"]
				.as_array()
				.unwrap()
				.iter()
				.any(|b| b["bucket"] == physical && b["endpoint"] == endpoint && b["created"] == true),
			"custom fixture bucket must have a verified owned creation receipt"
		);
	}
	let admin = fixture.login().await;
	let access = std::env::var("HYDRA_DATA_SOURCE_ACCESS").unwrap_or_else(|_| format!("local-{}", Uuid::new_v4()));
	let secret = std::env::var("HYDRA_DATA_SOURCE_SECRET").unwrap_or_else(|_| "local-data-test-synthetic-secret".into());
	let existing = fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_opt(
			"SELECT c.profile_id FROM backend_credential c JOIN key_material k ON k.id=c.key_material_id WHERE k.access_key_id=$1 AND NOT k.deleted AND NOT c.deleted",
			&[&access],
		)
		.await
		.unwrap();
	let credential = if let Some(row) = existing {
		row.get::<_, Uuid>(0)
	} else {
		let credential = fixture
			.call(
				"POST",
				"/credentials",
				json!({"name":"synthetic-local-profile","keyPair":{"accessKeyId":access,"secretAccessKey":secret}}),
				&admin,
				None,
				None,
			)
			.await;
		assert_eq!(credential.status, 201);
		Uuid::parse_str(credential.body["id"].as_str().unwrap()).unwrap()
	};
	let id = Uuid::new_v4();
	let db = fixture.state.pool.get().await.unwrap();
	db.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'time_order','off') ON CONFLICT DO NOTHING",
		&[&bucket],
	)
	.await
	.unwrap();
	db.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,applied_config_generation,applied_credential_generation) VALUES($1,$2,$2,$3,'us-east-1','path',$4,0,0)", &[&id,&endpoint,&physical,&credential]).await.unwrap();
	db.execute(
		"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state,read_priority) VALUES($1,$2,$3,'active',$4)",
		&[&Uuid::new_v4(), &bucket, &id, &(route as i32)],
	)
	.await
	.unwrap();
	db.execute("UPDATE virtual_bucket SET state='active' WHERE id=$1", &[&bucket]).await.unwrap();
	db.execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,limits,evidence_level,verified_at,probe_version,reason) VALUES($1,0,0,'PutGetHead','basic','supported','{}','functional_positive',clock_timestamp(),'local-test','Controlled fixture; not provider evidence')", &[&id]).await.unwrap();
	drop(db);
	let native = Native::new(
		&Descriptor {
			endpoint: endpoint.into(),
			bucket: physical.into(),
			region: "us-east-1".into(),
			path_style: true,
		},
		&access,
		SecretString::from(secret),
		Some(&fixture.state.source_trust[0].1),
	)
	.unwrap();
	if target.is_some() {
		let journal = s3_hydra::sources::journal::Journal::start(fixture.state.pool.clone(), id, 0, 0).await.unwrap();
		let mut probe = s3_hydra::sources::probe::Probe {
			native: &native,
			journal: &journal,
			evidence: Vec::new(),
		};
		let checked = Box::pin(probe.matrix()).await;
		let clean = probe.cleanup().await;
		checked.unwrap();
		clean.unwrap();
		return (id, native);
	}
	let journal = s3_hydra::sources::journal::Journal::start(fixture.state.pool.clone(), id, 0, 0).await.unwrap();
	let mut probe = s3_hydra::sources::probe::Probe {
		native: &native,
		journal: &journal,
		evidence: Vec::new(),
	};
	probe.read_versioning().await.unwrap();
	probe.cleanup().await.unwrap();
	use aws_sdk_s3::error::ProvideErrorMetadata;
	for feature in ["if_match", "if_none_match"] {
		let probe = format!("s05-{}", Uuid::new_v4());
		let initial = native
			.client
			.put_object()
			.bucket(physical)
			.key(&probe)
			.body(b"capability".to_vec().into())
			.send()
			.await
			.unwrap();
		let builder = native
			.client
			.put_object()
			.bucket(physical)
			.key(&probe)
			.body(b"must-not-replace".to_vec().into());
		let negative = if feature == "if_match" {
			builder.if_match("\"not-a-match\"").send().await
		} else {
			builder.if_none_match("*").send().await
		};
		let rejected = negative
			.as_ref()
			.is_err_and(|e| e.as_service_error().and_then(|e| e.code()) == Some("PreconditionFailed"));
		let positive = if feature == "if_match" {
			native
				.client
				.put_object()
				.bucket(physical)
				.key(&probe)
				.if_match(initial.e_tag().unwrap())
				.body(b"capability".to_vec().into())
				.send()
				.await
				.is_ok()
		} else {
			true
		};
		fixture.state.pool.get().await.unwrap().execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,limits,evidence_level,verified_at,probe_version,reason) VALUES($1,0,0,'PutObject',$2,$3,'{}','functional_positive_negative',clock_timestamp(),'local-test','Actual local fixture condition controls; not provider evidence')", &[&id,&feature,&if rejected&&positive{"supported"}else{"unsupported"}]).await.unwrap();
		native.client.delete_object().bucket(physical).key(&probe).send().await.unwrap();
	}
	let probe = format!("s05-{}", Uuid::new_v4());
	native
		.client
		.put_object()
		.bucket(physical)
		.key(&probe)
		.body(b"previous-native-object".to_vec().into())
		.send()
		.await
		.unwrap();
	let upload = native
		.client
		.create_multipart_upload()
		.bucket(physical)
		.key(&probe)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let before = native
		.client
		.get_object()
		.bucket(physical)
		.key(&probe)
		.send()
		.await
		.unwrap()
		.body
		.collect()
		.await
		.unwrap()
		.into_bytes();
	native
		.client
		.abort_multipart_upload()
		.bucket(physical)
		.key(&probe)
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	let after = native.client.get_object().bucket(physical).key(&probe).send().await;
	let intact = if let Ok(after) = after {
		after.body.collect().await.unwrap().into_bytes().as_ref() == b"previous-native-object"
	} else {
		false
	};
	fixture.state.pool.get().await.unwrap().execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,limits,evidence_level,verified_at,probe_version,reason) VALUES($1,0,0,'Multipart','staging_preserves_current',$2,'{}','functional_positive_negative',clock_timestamp(),'local-test','Actual Create/Abort preserves prior bytes; not provider evidence')", &[&id,&if intact&&before.as_ref()==b"previous-native-object"{"supported"}else{"unsupported"}]).await.unwrap();
	native.client.delete_object().bucket(physical).key(&probe).send().await.unwrap();
	(id, native)
}
