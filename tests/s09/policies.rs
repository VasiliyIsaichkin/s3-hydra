use super::control::control;
use super::{support::Fixture, versioned};
use serde_json::{Value, json};
use uuid::Uuid;

async fn applied(f: &Fixture, path: &str, admin: &super::support::Session) -> Value {
	tokio::time::timeout(std::time::Duration::from_secs(12), async {
		loop {
			let policy = f.call("GET", path, Value::Null, admin, None, None).await;
			assert_eq!(policy.status, 200, "{}", policy.raw);
			if policy.body["applyState"] == "applied" {
				break policy.body;
			}
			if policy.body["applyState"] == "blocked" {
				panic!("native policy blocked: {}", policy.body);
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("explicit policy must reach native readback, not merely management ACK")
}

#[tokio::test]
async fn t09_policy_fixture_cors_is_explicit_idempotent_read_back_and_null_stops_managing() {
	let f = Fixture::new().await;
	for route in ["A", "B"] {
		assert_eq!(control("policy-fixture", json!({"route":route,"enabled":true})).await, 200);
	}
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/policy");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	assert_eq!(old.status, 200, "{}", old.raw);
	assert!(old.raw.to_lowercase().contains("etag:"), "policy revision must also be an HTTP ETag");
	let body = json!({"nativeSettings":{"cors":{"rules":[{"id":"photos","allowedOrigins":["https://shop.example.invalid"],"allowedMethods":["GET","HEAD"],"exposeHeaders":["ETag"],"maxAgeSeconds":600}]}}});
	let idem = Uuid::new_v4().to_string();
	let changed = f.call("PATCH", &path, body.clone(), &admin, old.body["revision"].as_str(), Some(&idem)).await;
	assert_eq!(changed.status, 202, "{}", changed.raw);
	let replay = f.call("PATCH", &path, body, &admin, old.body["revision"].as_str(), Some(&idem)).await;
	assert_eq!(replay.body, changed.body);
	let result = applied(&f, &path, &admin).await;
	assert_eq!(result["appliedSources"].as_array().unwrap().len(), 2);
	for (_, native) in &sources {
		let cors = native.client.get_bucket_cors().bucket(&native.descriptor.bucket).send().await.unwrap();
		assert_eq!(cors.cors_rules().len(), 1);
		assert_eq!(cors.cors_rules()[0].allowed_origins(), &["https://shop.example.invalid"]);
	}
	f.expect(
		"PATCH",
		&path,
		json!({"conflictMode":"primary_site"}),
		&admin,
		old.body["revision"].as_str(),
		412,
	)
	.await;
	f.expect(
		"PATCH",
		&path,
		json!({"nativeSettings":{"cors":null}}),
		&admin,
		result["revision"].as_str(),
		202,
	)
	.await;
	applied(&f, &path, &admin).await;
	for (_, native) in &sources {
		assert_eq!(
			native
				.client
				.get_bucket_cors()
				.bucket(&native.descriptor.bucket)
				.send()
				.await
				.unwrap()
				.cors_rules()
				.len(),
			1,
			"null never clears native CORS"
		);
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
}

async fn patch_cors(f: &Fixture, bucket: Uuid, admin: &super::support::Session) -> super::support::Reply {
	let path = format!("/buckets/{bucket}/policy");
	let old = f.call("GET", &path, Value::Null, admin, None, None).await;
	f.call(
		"PATCH",
		&path,
		json!({"nativeSettings":{"cors":{"rules":[{"allowedOrigins":["https://shop.example.invalid"],"allowedMethods":["GET"]}]}}}),
		admin,
		old.body["revision"].as_str(),
		None,
	)
	.await
}

#[tokio::test]
async fn t09_policy_fixture_attach_rejects_missing_write_evidence_and_applies_before_inventory() {
	let f = Fixture::new().await;
	for route in ["A", "B"] {
		assert_eq!(control("policy-fixture", json!({"route":route,"enabled":true})).await, 200);
	}
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let admin = f.login().await;
	assert_eq!(patch_cors(&f, bucket, &admin).await.status, 202);
	applied(&f, &format!("/buckets/{bucket}/policy"), &admin).await;
	let other = f.bucket().await;
	let candidates = versioned::sources(&f, other).await;
	let candidate = candidates[0].0;
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.batch_execute(&format!("DELETE FROM inventory_job WHERE binding_id IN (SELECT id FROM bucket_source WHERE source_id='{candidate}'); DELETE FROM observation_checkpoint WHERE source_id='{candidate}'; DELETE FROM bucket_source WHERE source_id='{candidate}'"))
		.await
		.unwrap();
	let path = format!("/buckets/{bucket}");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	let rejected = f
		.call(
			"POST",
			&format!("{path}/sources"),
			json!({"sourceId":candidate}),
			&admin,
			old.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(rejected.status, 409, "{}", rejected.raw);
	assert!(rejected.raw.contains("PutBucketCors"));
	// Explicit application to the candidate's original logical bucket supplies
	// actual write/readback evidence; no fabricated supported row is inserted.
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state,read_priority) VALUES($1,$2,$3,'active',0)",
			&[&Uuid::new_v4(), &other, &candidate],
		)
		.await
		.unwrap();
	assert_eq!(patch_cors(&f, other, &admin).await.status, 202);
	applied(&f, &format!("/buckets/{other}/policy"), &admin).await;
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.batch_execute(&format!("DELETE FROM inventory_job WHERE binding_id IN (SELECT id FROM bucket_source WHERE source_id='{candidate}'); DELETE FROM observation_checkpoint WHERE source_id='{candidate}'; DELETE FROM bucket_source WHERE source_id='{candidate}'"))
		.await
		.unwrap();
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	let attached = f
		.call(
			"POST",
			&format!("{path}/sources"),
			json!({"sourceId":candidate}),
			&admin,
			old.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(attached.status, 202, "{}", attached.raw);
	tokio::time::timeout(std::time::Duration::from_secs(12),async{loop {
		let row=f.state.pool.get().await.unwrap().query_one("SELECT b.applied_state,a.state FROM bucket_source b JOIN native_policy_application a ON a.bucket_id=b.bucket_id AND a.source_id=b.source_id WHERE b.bucket_id=$1 AND b.source_id=$2", &[&bucket,&candidate]).await.unwrap();
		if row.get::<_,String>(0)=="active" {assert_eq!(row.get::<_,String>(1),"applied");break;}
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	}}).await.expect("compatible attachment must reach policy readback and inventory");
	versioned::cleanup(&sources).await;
	versioned::cleanup(&candidates).await;
	f.stop().await;
}

async fn terminal(f: &Fixture, bucket: Uuid, admin: &super::support::Session) -> Value {
	let path = format!("/buckets/{bucket}/policy");
	tokio::time::timeout(std::time::Duration::from_secs(12), async {
		loop {
			let p = f.call("GET", &path, Value::Null, admin, None, None).await;
			if matches!(p.body["applyState"].as_str(), Some("blocked" | "partial" | "applied"))
				&& p.body["appliedSources"].as_array().unwrap().iter().all(|s| s["state"] != "pending")
			{
				break p.body;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap()
}

#[tokio::test]
async fn t09_policy_native_minio_cors_limit_is_reported_without_emulation() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let admin = f.login().await;
	assert_eq!(patch_cors(&f, bucket, &admin).await.status, 202);
	let p = terminal(&f, bucket, &admin).await;
	assert_eq!(p["applyState"], "blocked");
	for (source, native) in &sources {
		assert_eq!(
			native
				.client
				.get_bucket_cors()
				.bucket(&native.descriptor.bucket)
				.send()
				.await
				.unwrap_err()
				.raw_response()
				.unwrap()
				.status()
				.as_u16(),
			404
		);
		let evidence=f.state.pool.get().await.unwrap().query_opt("SELECT state FROM capability_evidence WHERE source_id=$1 AND operation='PutBucketCors' AND feature='native_policy' AND evidence_level='configuration_write'",&[source]).await.unwrap();
		assert_eq!(
			evidence.map(|r| r.get::<_, String>(0)),
			Some("unsupported".into()),
			"actual501 is a write limitation, not merely unknown"
		);
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_policy_fixture_partial_denial_and_unknown_outcome_remain_durable() {
	for lost in [false, true] {
		let f = Fixture::new().await;
		for route in ["A", "B"] {
			assert_eq!(control("policy-fixture", json!({"route":route,"enabled":true})).await, 200);
		}
		let bucket = f.bucket().await;
		let sources = versioned::sources(&f, bucket).await;
		let (aid, a) = &sources[0];
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":if lost{"lost-response-after-commit"}else{"status"},"status":403,"method":"PUT","queryKey":"cors"}})
			)
			.await,
			200
		);
		let admin = f.login().await;
		assert_eq!(patch_cors(&f, bucket, &admin).await.status, 202);
		let p = terminal(&f, bucket, &admin).await;
		assert_eq!(p["applyState"], "partial");
		let db = f.state.pool.get().await.unwrap();
		let row = db
			.query_one(
				"SELECT state FROM native_policy_attempt WHERE bucket_id=$1 AND source_id=$2 AND field='cors'",
				&[&bucket, aid],
			)
			.await
			.unwrap();
		assert_eq!(row.get::<_, String>(0), if lost { "unknown" } else { "rejected" });
		let count: i64 = db
			.query_one("SELECT count(*) FROM native_policy_attempt WHERE bucket_id=$1", &[&bucket])
			.await
			.unwrap()
			.get(0);
		drop(db);
		if lost {
			assert_eq!(
				a.client.get_bucket_cors().bucket(&a.descriptor.bucket).send().await.unwrap().cors_rules().len(),
				1,
				"readback may see data but cannot fence a lost native outcome"
			);
			let path = format!("/buckets/{bucket}/policy");
			f.expect("PATCH", &path, json!({"nativeSettings":{"cors":null}}), &admin, p["revision"].as_str(), 409)
				.await;
		}
		super::support::lifecycle::control("stop").await;
		super::support::lifecycle::control("restart").await;
		let after = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM native_policy_attempt WHERE bucket_id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, i64>(0);
		assert_eq!(after, count, "restart must not retry a rejected or unknown settings mutation");
		versioned::cleanup(&sources).await;
		f.stop().await;
	}
}

#[tokio::test]
async fn t09_policy_native_lifecycle_is_applied_read_back_and_explicitly_cleared() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/policy");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	let rules = json!({"rules":[{"id":"photos","enabled":true,"filter":{"prefix":"photos/"},"expiration":{"kind":"days","days":365}}]});
	f.expect(
		"PATCH",
		&path,
		json!({"nativeSettings":{"lifecycle":rules}}),
		&admin,
		old.body["revision"].as_str(),
		202,
	)
	.await;
	let policy = applied(&f, &path, &admin).await;
	for (_, native) in &sources {
		let actual = native
			.client
			.get_bucket_lifecycle_configuration()
			.bucket(&native.descriptor.bucket)
			.send()
			.await
			.unwrap();
		assert_eq!(actual.rules().len(), 1);
		assert!(
			actual
				.rules()
				.iter()
				.any(|r| r.id() == Some("photos") && r.expiration().and_then(|e| e.days()) == Some(365))
		);
	}
	f.expect(
		"PATCH",
		&path,
		json!({"nativeSettings":{"lifecycle":{"rules":[]}}}),
		&admin,
		policy["revision"].as_str(),
		202,
	)
	.await;
	applied(&f, &path, &admin).await;
	for (_, native) in &sources {
		assert_eq!(
			native
				.client
				.get_bucket_lifecycle_configuration()
				.bucket(&native.descriptor.bucket)
				.send()
				.await
				.unwrap_err()
				.raw_response()
				.unwrap()
				.status()
				.as_u16(),
			404
		);
	}
	let deletions: i64 = f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM capability_evidence WHERE feature='native_policy' AND operation='DeleteBucketLifecycle' AND evidence_level='configuration_write' AND state='supported'", &[]).await.unwrap().get(0);
	assert_eq!(deletions, 2, "clearing lifecycle proves DELETE permission separately from PUT");
	versioned::cleanup(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_policy_without_sources_completes_and_targets_the_bucket() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
			&[&bucket],
		)
		.await
		.unwrap();
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/policy");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	let changed = f
		.call(
			"PATCH",
			&path,
			json!({"nativeAuditInterval":"36h"}),
			&admin,
			old.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(changed.status, 202, "{}", changed.raw);
	assert_eq!(changed.body["targets"][0]["resourceType"], "bucket");
	assert_eq!(changed.body["targets"][0]["resourceId"], bucket.to_string());
	assert_eq!(changed.body["state"], "succeeded", "there are no native applications to wait for");
	let p = applied(&f, &path, &admin).await;
	assert_eq!(p["desired"]["nativeAuditInterval"], "129600s");
	f.stop().await;
}

#[tokio::test]
async fn t09_policy_versioning_transition_blocks_mpu_preserves_reads_and_refreshes_modes() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	super::reconcile(&f, bucket, sources[0].0).await;
	let keys = super::data::own_key(&f, bucket, "read_write").await;
	let sdk = super::data::lb_client(&f, &keys, bucket);
	let key = format!("t09-policy-version-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"before-transition".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let open = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key("policy-busy-mpu")
		.send()
		.await
		.unwrap();
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/policy");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	f.expect("PATCH", &path, json!({"versioningMode":"disabled"}), &admin, old.body["revision"].as_str(), 409)
		.await;
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key("policy-busy-mpu")
		.upload_id(open.upload_id().unwrap())
		.send()
		.await
		.unwrap();
	let upload = Uuid::parse_str(open.upload_id().unwrap()).unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(12), async {
		loop {
			let terminal: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT state='aborted' AND cleanup_state='clean' FROM multipart_upload WHERE logical_upload_id=$1",
					&[&upload],
				)
				.await
				.unwrap()
				.get(0);
			if terminal {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("Abort ACK does not imply that late native Create/cleanup already settled");
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"response-barrier","barrier":"policy-mode","method":"PUT","queryKey":"versioning"}})
		)
		.await,
		200
	);
	f.expect("PATCH", &path, json!({"versioningMode":"disabled"}), &admin, old.body["revision"].as_str(), 202)
		.await;
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"policy-mode"})).await, 200);
	let current = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	assert_eq!(
		current.body.collect().await.unwrap().into_bytes().as_ref(),
		b"before-transition",
		"safe known historical copies remain readable during a mixed transition"
	);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"policy-mode"})).await, 200);
	let suspended = applied(&f, &path, &admin).await;
	let changed = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"suspended-write".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(changed.version_id(), Some("null"));
	versioned::settled(&f, bucket).await;
	super::reconcile(&f, bucket, sources[0].0).await;
	let a = &sources[0].1;
	a.client
		.put_object()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.body(b"external-null-overwrite".to_vec().into())
		.send()
		.await
		.unwrap();
	super::reconcile(&f, bucket, sources[0].0).await;
	versioned::settled(&f, bucket).await;
	let external = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	assert_eq!(
		external.body.collect().await.unwrap().into_bytes().as_ref(),
		b"external-null-overwrite",
		"a mutable null ID is not immutable native identity"
	);
	a.client.delete_object().bucket(&a.descriptor.bucket).key(&key).send().await.unwrap();
	super::reconcile(&f, bucket, sources[0].0).await;
	versioned::settled(&f, bucket).await;
	assert_eq!(
		sdk.head_object()
			.bucket(bucket.to_string())
			.key(&key)
			.send()
			.await
			.unwrap_err()
			.raw_response()
			.unwrap()
			.status()
			.as_u16(),
		404,
		"a null delete marker replaces the null payload"
	);
	f.expect("PATCH", &path, json!({"versioningMode":"enabled"}), &admin, suspended["revision"].as_str(), 202)
		.await;
	applied(&f, &path, &admin).await;
	let enabled = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"enabled-again".to_vec().into())
		.send()
		.await
		.unwrap();
	assert!(enabled.version_id().is_some_and(|v| v != "null"));
	versioned::settled(&f, bucket).await;
	versioned::cleanup(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_policy_first_enable_preserves_known_null_version_and_exact_external_deletion() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let (aid, a) = &sources[0];
	let keys = super::data::own_key(&f, bucket, "read_write").await;
	let sdk = super::data::lb_client(&f, &keys, bucket);
	let key = Uuid::new_v4().to_string();
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"before-first-enable".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	for (source, _) in &sources {
		super::reconcile(&f, bucket, *source).await;
	}
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/policy");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	f.expect("PATCH", &path, json!({"versioningMode":"enabled"}), &admin, old.body["revision"].as_str(), 202)
		.await;
	applied(&f, &path, &admin).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"after-first-enable".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let old = sdk.get_object().bucket(bucket.to_string()).key(&key).version_id("null").send().await.unwrap();
	assert_eq!(old.body.collect().await.unwrap().into_bytes().as_ref(), b"before-first-enable");
	for (source, _) in &sources {
		super::reconcile(&f, bucket, *source).await;
	}
	assert_eq!(
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM object_version WHERE bucket_id=$1 AND key_bytes=$2 AND removed_at IS NULL",
				&[&bucket, &key.as_bytes()]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
		2,
		"enabling versioning and observer rediscovery must not clone the known null version"
	);
	a.client
		.delete_object()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.version_id("null")
		.send()
		.await
		.unwrap();
	super::reconcile(&f, bucket, *aid).await;
	assert!(
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT removed_at IS NOT NULL FROM object_version WHERE bucket_id=$1 AND key_bytes=$2 AND wire_version_id='null'",
				&[&bucket, &key.as_bytes()]
			)
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	versioned::settled(&f, bucket).await;
	versioned::cleanup(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_policy_native_lifecycle_independent_sdk_control() {
	use aws_sdk_s3::error::ProvideErrorMetadata;
	use aws_sdk_s3::types::{
		AbortIncompleteMultipartUpload, BucketLifecycleConfiguration, ExpirationStatus, LifecycleExpiration, LifecycleRule, LifecycleRuleFilter,
	};
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	for (_, native) in &sources {
		let config = BucketLifecycleConfiguration::builder()
			.rules(
				LifecycleRule::builder()
					.id("photos")
					.status(ExpirationStatus::Enabled)
					.filter(LifecycleRuleFilter::builder().prefix("photos/").build())
					.expiration(LifecycleExpiration::builder().days(365).build())
					.build()
					.unwrap(),
			)
			.rules(
				LifecycleRule::builder()
					.id("incomplete")
					.status(ExpirationStatus::Enabled)
					.filter(LifecycleRuleFilter::builder().prefix("").build())
					.abort_incomplete_multipart_upload(AbortIncompleteMultipartUpload::builder().days_after_initiation(7).build())
					.build()
					.unwrap(),
			)
			.build()
			.unwrap();
		let baseline = BucketLifecycleConfiguration::builder().rules(config.rules()[0].clone()).build().unwrap();
		native
			.client
			.put_bucket_lifecycle_configuration()
			.bucket(&native.descriptor.bucket)
			.lifecycle_configuration(baseline)
			.send()
			.await
			.unwrap();
		let response = native
			.client
			.put_bucket_lifecycle_configuration()
			.bucket(&native.descriptor.bucket)
			.lifecycle_configuration(config)
			.send()
			.await;
		let error = response.expect_err("pinned native fixture does not support AbortIncompleteMultipartUpload rule");
		assert_eq!(error.code(), Some("InvalidArgument"));
		let unchanged = native
			.client
			.get_bucket_lifecycle_configuration()
			.bucket(&native.descriptor.bucket)
			.send()
			.await
			.unwrap();
		assert_eq!(unchanged.rules().len(), 1, "unsupported form must not erase the valid expiry rule");
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_native_null_marker_delete_after_reenable_independent_control() {
	use aws_sdk_s3::types::{BucketVersioningStatus, VersioningConfiguration};
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	for (_, native) in &sources {
		let key = Uuid::new_v4().to_string();
		native
			.client
			.put_bucket_versioning()
			.bucket(&native.descriptor.bucket)
			.versioning_configuration(VersioningConfiguration::builder().status(BucketVersioningStatus::Suspended).build())
			.send()
			.await
			.unwrap();
		native
			.client
			.put_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.body(b"null-payload".to_vec().into())
			.send()
			.await
			.unwrap();
		let _marker = native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
		let before = native
			.client
			.list_object_versions()
			.bucket(&native.descriptor.bucket)
			.prefix(&key)
			.send()
			.await
			.unwrap();
		assert_eq!(before.delete_markers().len(), 1, "{before:?}");
		assert_eq!(before.delete_markers()[0].version_id(), Some("null"));
		native
			.client
			.put_bucket_versioning()
			.bucket(&native.descriptor.bucket)
			.versioning_configuration(VersioningConfiguration::builder().status(BucketVersioningStatus::Enabled).build())
			.send()
			.await
			.unwrap();
		let result = native
			.client
			.delete_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.version_id("null")
			.customize()
			.mutate_request(|r| assert!(r.uri().to_string().contains("versionId=null")))
			.send()
			.await
			.unwrap();
		let listed = native
			.client
			.list_object_versions()
			.bucket(&native.descriptor.bucket)
			.prefix(&key)
			.send()
			.await
			.unwrap();
		if !listed.delete_markers().is_empty() {
			let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
			let port = manifest["ports"][if native.descriptor.endpoint == manifest["sources"][0]["origin"].as_str().unwrap() {
				"s3a"
			} else {
				"s3b"
			}]
			.as_u64()
			.unwrap();
			let direct = super::data::client(
				format!("127.0.0.1:{port}").parse().unwrap(),
				&std::env::var("HYDRA_DATA_SOURCE_ACCESS").unwrap(),
				&std::env::var("HYDRA_DATA_SOURCE_SECRET").unwrap(),
			);
			direct
				.delete_object()
				.bucket(&native.descriptor.bucket)
				.key(&key)
				.version_id("null")
				.send()
				.await
				.unwrap();
			let after = direct
				.list_object_versions()
				.bucket(&native.descriptor.bucket)
				.prefix(&key)
				.send()
				.await
				.unwrap();
			if !after.delete_markers().is_empty() {
				let deleted = direct
					.delete_objects()
					.bucket(&native.descriptor.bucket)
					.delete(
						aws_sdk_s3::types::Delete::builder()
							.objects(aws_sdk_s3::types::ObjectIdentifier::builder().key(&key).version_id("null").build().unwrap())
							.build()
							.unwrap(),
					)
					.send()
					.await
					.unwrap();
				let bulk = direct
					.list_object_versions()
					.bucket(&native.descriptor.bucket)
					.prefix(&key)
					.send()
					.await
					.unwrap();
				assert!(
					bulk.delete_markers().is_empty(),
					"both direct APIs fail exact null marker cleanup: response={deleted:?}, remaining={bulk:?}"
				);
				continue;
			}
			assert!(
				after.delete_markers().is_empty(),
				"direct independent native null delete failed; via-proxy result={result:?} before={listed:?} after={after:?}"
			);
		}
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_policy_native_default_lock_never_weakens_protection() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::protected_sources(&f, bucket).await;
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/policy");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	f.expect(
		"PATCH",
		&path,
		json!({"nativeSettings":{"objectLock":{"enabled":true,"defaultRetention":{"mode":"GOVERNANCE","unit":"days","value":2}}}}),
		&admin,
		old.body["revision"].as_str(),
		202,
	)
	.await;
	let policy = applied(&f, &path, &admin).await;
	f.expect(
		"PATCH",
		&path,
		json!({"nativeSettings":{"objectLock":{"enabled":true,"defaultRetention":{"mode":"GOVERNANCE","unit":"days","value":1}}}}),
		&admin,
		policy["revision"].as_str(),
		202,
	)
	.await;
	let blocked = terminal(&f, bucket, &admin).await;
	assert_eq!(blocked["applyState"], "blocked");
	for (_, native) in &sources {
		let actual = native
			.client
			.get_object_lock_configuration()
			.bucket(&native.descriptor.bucket)
			.send()
			.await
			.unwrap();
		assert_eq!(
			actual.object_lock_configuration().unwrap().rule().unwrap().default_retention().unwrap().days(),
			Some(2)
		);
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
}
