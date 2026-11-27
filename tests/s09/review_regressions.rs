use super::{control::control, data, support::Fixture, versioned};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

async fn applied(f: &Fixture, bucket: Uuid, source: Uuid) {
	tokio::time::timeout(Duration::from_secs(45), async {
		loop {
			let state: String = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT state FROM native_policy_application WHERE bucket_id=$1 AND source_id=$2",
					&[&bucket, &source],
				)
				.await
				.unwrap()
				.get(0);
			if state == "applied" {
				break;
			}
			assert_ne!(state, "blocked", "a transient read failure must remain retryable");
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	})
	.await
	.expect("native-policy retry must wake at its deadline without another PATCH");
}

#[tokio::test]
async fn t09_old_policy_readback_cannot_poison_current_capability_evidence() {
	let f = Fixture::new().await;
	for route in ["A", "B"] {
		assert_eq!(control("policy-fixture", json!({"route":route,"enabled":true})).await, 200);
	}
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let source = sources[0].0;
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/policy");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"response-barrier","barrier":"policy-old-write","method":"PUT","queryKey":"cors"}})
		)
		.await,
		200
	);
	let body = |origin: &str| json!({"nativeSettings":{"cors":{"rules":[{"allowedOrigins":[origin],"allowedMethods":["GET"]}]}}});
	f.expect("PATCH", &path, body("https://one.example.invalid"), &admin, old.body["revision"].as_str(), 202)
		.await;
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"policy-old-write"})).await, 200);
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"barrier","barrier":"policy-old-readback","method":"GET","queryKey":"cors"}})
		)
		.await,
		200
	);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"policy-old-write"})).await, 200);
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"policy-old-readback"})).await, 200);
	let first = f.call("GET", &path, Value::Null, &admin, None, None).await;
	let revision = first.body["revision"].as_str().unwrap().to_owned();
	f.expect("PATCH", &path, body("https://two.example.invalid"), &admin, Some(&revision), 202)
		.await;
	tokio::time::timeout(Duration::from_secs(3), applied(&f, bucket, source))
		.await
		.expect("new apply must finish before the old readback deadline");
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"policy-old-readback"})).await, 200);
	let directory = std::path::PathBuf::from(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap())
		.parent()
		.unwrap()
		.to_owned();
	tokio::time::timeout(Duration::from_secs(12), async {
		loop {
			let finished = (0..2).any(|i| {
				std::fs::read_to_string(directory.join(format!("hydra-{i}.log")))
					.unwrap()
					.lines()
					.filter_map(|l| serde_json::from_str::<Value>(l).ok())
					.any(|e| e["event"] == "native_policy_job_finished" && e["revision"] == revision && e["sourceId"] == source.to_string())
			});
			if finished {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("observe exact old job completion rather than guessing with a sleep");
	let state:String=f.state.pool.get().await.unwrap().query_one("SELECT state FROM capability_evidence WHERE source_id=$1 AND operation='PutBucketCors' AND feature='native_policy' AND evidence_level='configuration_write'", &[&source]).await.unwrap().get(0);
	assert_eq!(
		state, "supported",
		"stale readback cannot overwrite evidence established by a newer desired revision"
	);
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_review_transient_native_audit_recovers_without_admin_patch_or_write_replay() {
	let f = Fixture::new().await;
	for route in ["A", "B"] {
		assert_eq!(control("policy-fixture", json!({"route":route,"enabled":true})).await, 200);
	}
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let (source, native) = &sources[0];
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/policy");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	f.expect(
		"PATCH",
		&path,
		json!({"nativeAuditInterval":"2s","nativeSettings":{"cors":{"rules":[{"allowedOrigins":["https://shop.example.invalid"],"allowedMethods":["GET"]}]}}}),
		&admin,
		old.body["revision"].as_str(),
		202,
	)
	.await;
	for (id, _) in &sources {
		applied(&f, bucket, *id).await;
	}
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":503,"method":"GET","queryKey":"cors"}})
		)
		.await,
		200
	);
	native.client.delete_bucket_cors().bucket(&native.descriptor.bucket).send().await.unwrap();
	tokio::time::timeout(Duration::from_secs(10), async {
		loop {
			let row = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT state,last_error FROM native_policy_application WHERE bucket_id=$1 AND source_id=$2",
					&[&bucket, source],
				)
				.await
				.unwrap();
			if row.get::<_, Option<String>>(1).is_some() {
				assert_eq!(row.get::<_, String>(0), "pending", "transient read cannot permanently disable future audits");
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	applied(&f, bucket, *source).await;
	let cors = native.client.get_bucket_cors().bucket(&native.descriptor.bucket).send().await.unwrap();
	assert_eq!(cors.cors_rules()[0].allowed_origins(), &["https://shop.example.invalid"]);
	let attempts: i64 = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT count(*) FROM native_policy_attempt WHERE bucket_id=$1 AND source_id=$2 AND field='cors'",
			&[&bucket, source],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(
		attempts, 2,
		"only initial apply and confirmed drift repair may write; failed reads do not replay a successful write"
	);
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_review_off_failure_survives_later_pages_and_restart_then_retries() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let (source, native) = &sources[0];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	futures_util::stream::iter(0..33)
		.for_each_concurrent(8, |i| {
			let sdk = &sdk;
			async move {
				sdk.put_object()
					.bucket(bucket.to_string())
					.key(format!("review-off-{i:02}"))
					.body(vec![i as u8].into())
					.send()
					.await
					.unwrap();
			}
		})
		.await;
	versioned::settled(&f, bucket).await;
	super::reconcile(&f, bucket, *source).await;
	super::support::lifecycle::control("stop").await;
	let before: Option<String> = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT last_success::text FROM observation_checkpoint WHERE source_id=$1", &[source])
		.await
		.unwrap()
		.get(0);
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources/{source}");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	f.expect("PATCH", &path, json!({"observeExternal":false}), &admin, old.body["revision"].as_str(), 200)
		.await;
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key("review-off-00")
		.body(b"external-drift".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":503,"method":"HEAD","path":format!("/{}/review-off-00",native.descriptor.bucket)}})
		)
		.await,
		200
	);
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	let operation = f
		.call("POST", &format!("{path}/reconcile"), json!({}), &admin, old.body["revision"].as_str(), None)
		.await;
	assert_eq!(operation.status, 202, "{}", operation.raw);
	let operation = Uuid::parse_str(operation.body["id"].as_str().unwrap()).unwrap();
	super::support::lifecycle::control("restart").await;
	tokio::time::timeout(Duration::from_secs(12),async {
		loop {
			let row=f.state.pool.get().await.unwrap().query_one("SELECT phase,last_success::text,lease_owner,(SELECT count(*) FROM observed_object v WHERE v.source_id=o.source_id AND v.observation_generation=o.mode_epoch AND v.candidate_state='pending' AND v.verification_kind='authority'),EXISTS(SELECT 1 FROM observed_object v WHERE v.source_id=o.source_id AND v.observation_generation=o.mode_epoch AND v.key_bytes=convert_to('review-off-00','UTF8') AND v.candidate_state='pending' AND v.verification_kind='authority') FROM observation_checkpoint o WHERE source_id=$1", &[source]).await.unwrap();
			if ["idle","failed"].contains(&row.get::<_,String>(0).as_str()) && row.get::<_,Option<Uuid>>(2).is_none() {
				// The source cooldown may defer later Keys too. The originally failed
				// Key must specifically survive; every deferred check remains durable.
				assert!((1..=33).contains(&row.get::<_,i64>(3)),"pending checks must be bounded by the known catalog");
				assert!(row.get::<_,bool>(4),"early failed Key needs a durable retry after later pages finish");
				assert_eq!(row.get::<_,Option<String>>(1),before,"failed verification cannot advance clean last_success");
				break;
			}
			tokio::time::sleep(Duration::from_millis(30)).await;
		}
	}).await.unwrap();
	let state: String = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT state FROM source_operation WHERE id=$1", &[&operation])
		.await
		.unwrap()
		.get(0);
	assert_eq!(
		state, "running",
		"manual operation is not cleanly complete while a known Key was never verified"
	);
	super::support::lifecycle::control("stop").await;
	super::support::lifecycle::control("restart").await;
	tokio::time::timeout(Duration::from_secs(45), async {
		loop {
			let state: String = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT state FROM source_operation WHERE id=$1", &[&operation])
				.await
				.unwrap()
				.get(0);
			if state != "running" {
				assert_eq!(state, "succeeded");
				break;
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	})
	.await
	.expect("stored retry must wake after restart without a full daily scan or another reconcile");
	versioned::settled(&f, bucket).await;
	let raw = native
		.client
		.get_object()
		.bucket(&native.descriptor.bucket)
		.key("review-off-00")
		.send()
		.await
		.unwrap();
	assert_eq!(raw.body.collect().await.unwrap().into_bytes().as_ref(), &[0]);
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}
