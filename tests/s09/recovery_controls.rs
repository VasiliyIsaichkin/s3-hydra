use super::{control::control, data, reconcile, support::Fixture, versioned};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t09_scheduled_scan_wakes_at_due_time_without_queue_polling_or_notifications() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, _) = data::source(&f, bucket, 0).await;
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources/{source}");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	f.expect(
		"PATCH",
		&path,
		json!({"observeExternal":false,"scanInterval":"2s"}),
		&admin,
		old.body["revision"].as_str(),
		200,
	)
	.await;
	reconcile(&f, bucket, source).await;
	let db = f.state.pool.get().await.unwrap();
	let before: f64 = db
		.query_one(
			"SELECT extract(epoch FROM last_success)::double precision FROM observation_checkpoint WHERE source_id=$1",
			&[&source],
		)
		.await
		.unwrap()
		.get(0);
	drop(db);
	tokio::time::timeout(Duration::from_secs(7), async {
		loop {
			let after: f64 = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT extract(epoch FROM last_success)::double precision FROM observation_checkpoint WHERE source_id=$1",
					&[&source],
				)
				.await
				.unwrap()
				.get(0);
			if after > before + 1.0 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("nearest scheduled deadline must wake without a management notification or a30s fallback poll");
	f.stop().await;
}

#[tokio::test]
async fn t09_version_presence_denial_does_not_block_other_keys_or_become_a_delete() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let (aid, a) = &sources[0];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let prefix = Uuid::new_v4().to_string();
	let first = format!("a-{prefix}");
	let second = format!("b-{prefix}");
	for key in [&first, &second] {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.body(b"version-presence".to_vec().into())
			.send()
			.await
			.unwrap();
	}
	versioned::settled(&f, bucket).await;
	reconcile(&f, bucket, *aid).await;
	let db = f.state.pool.get().await.unwrap();
	let row=db.query_one("SELECT r.id,p.native_version_id FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id JOIN replica_state p ON p.revision_id=r.id AND p.source_id=$1 WHERE h.bucket_id=$2 AND h.key_bytes=$3", &[aid,&bucket,&second.as_bytes()]).await.unwrap();
	let revision: Uuid = row.get(0);
	let native: String = row.get(1);
	drop(db);
	a.client
		.delete_object()
		.bucket(&a.descriptor.bucket)
		.key(&second)
		.version_id(native)
		.send()
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":403,"method":"GET","path":format!("/{}/{first}",a.descriptor.bucket),"queryKey":"versionId"}})
		)
		.await,
		200
	);
	reconcile(&f, bucket, *aid).await;
	assert!(
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT removed_at IS NOT NULL FROM object_version WHERE revision_id=$1", &[&revision])
			.await
			.unwrap()
			.get::<_, bool>(0),
		"one403 must not prevent proving another exact version deletion"
	);
	assert_eq!(
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM object_version WHERE bucket_id=$1 AND key_bytes=$2 AND removed_at IS NOT NULL",
				&[&bucket, &first.as_bytes()]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
	versioned::settled(&f, bucket).await;
	versioned::cleanup(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_native_policy_late_receipt_is_saved_but_old_generation_is_never_applied() {
	let f = Fixture::new().await;
	for route in ["A", "B"] {
		assert_eq!(control("policy-fixture", json!({"route":route,"enabled":true})).await, 200);
	}
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let (aid, _) = &sources[0];
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/policy");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"response-barrier","barrier":"policy-generation","method":"PUT","queryKey":"cors"}})
		)
		.await,
		200
	);
	f.expect(
		"PATCH",
		&path,
		json!({"nativeSettings":{"cors":{"rules":[{"allowedOrigins":["https://example.invalid"],"allowedMethods":["GET"]}]}}}),
		&admin,
		old.body["revision"].as_str(),
		202,
	)
	.await;
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"policy-generation"})).await, 200);
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE source_connection SET config_generation=config_generation+1 WHERE id=$1", &[aid])
		.await
		.unwrap();
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"policy-generation"})).await, 200);
	tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			let done = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM native_policy_attempt WHERE bucket_id=$1 AND source_id=$2 AND field='cors' AND state='succeeded')",
					&[&bucket, aid],
				)
				.await
				.unwrap()
				.get::<_, bool>(0);
			if done {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	let result = f.call("GET", &path, Value::Null, &admin, None, None).await;
	let source = result.body["appliedSources"]
		.as_array()
		.unwrap()
		.iter()
		.find(|s| s["sourceId"] == aid.to_string())
		.unwrap();
	assert_eq!(source["state"], "blocked");
	assert_eq!(source["reason"], "SourceGenerationChanged");
	assert_eq!(
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM capability_evidence WHERE source_id=$1 AND config_generation=1 AND evidence_level='configuration_write'",
				&[aid]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
	versioned::cleanup(&sources).await;
	f.stop().await;
}
