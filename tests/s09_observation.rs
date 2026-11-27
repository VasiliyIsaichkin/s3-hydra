#![deny(unsafe_code)]

#[path = "s09/authority.rs"]
mod authority;
#[path = "s09/concurrency.rs"]
mod concurrency;
use support::lifecycle::fixture_control as control;
#[path = "s09/controls.rs"]
mod controls;
#[path = "s09/external.rs"]
mod external;
#[path = "s09/versions.rs"]
mod external_versions;
#[path = "s09/faults.rs"]
mod faults;
#[path = "s09/legacy.rs"]
mod legacy;
#[path = "s09/policies.rs"]
mod policies;
#[path = "s09/read_failure.rs"]
mod read_failure;
#[path = "s09/reads.rs"]
mod reads;
#[path = "s09/recovery_controls.rs"]
mod recovery_controls;
#[path = "s09/retry.rs"]
mod retry;
#[path = "s09/review_regressions.rs"]
mod review_regressions;
#[path = "s09/scan.rs"]
mod scan;
#[path = "s09/site_pressure.rs"]
mod site_pressure;
#[path = "s09/throttle_recovery.rs"]
mod throttle_recovery;
#[path = "s09/throttle_state.rs"]
mod throttle_state;
#[path = "s09/throttling.rs"]
mod throttling;
#[allow(dead_code)]
#[path = "shared/versioned.rs"]
mod versioned;

#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;

use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
async fn t09_additional_binding_defaults_to_auto_without_replacing_primary() {
	let f = support::Fixture::new().await;
	let bucket = f.bucket().await;
	let (a, _) = data::source(&f, bucket, 0).await;
	let other = f.bucket().await;
	let (b, _) = data::source(&f, other, 1).await;
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("DELETE FROM bucket_source WHERE source_id=$1", &[&b])
		.await
		.unwrap();
	let admin = f.login().await;
	let old = f.call("GET", &format!("/buckets/{bucket}"), Value::Null, &admin, None, None).await;
	let attached = f
		.call(
			"POST",
			&format!("/buckets/{bucket}/sources"),
			json!({"sourceId":b}),
			&admin,
			old.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(attached.status, 202, "{}", attached.raw);
	let binding = f.call("GET", &format!("/buckets/{bucket}/sources/{b}"), Value::Null, &admin, None, None).await;
	assert!(
		binding.body["readPriority"].is_null(),
		"omitted priority on an additional binding means automatic fallback"
	);
	let primary = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT source_id FROM bucket_source WHERE bucket_id=$1 AND read_priority=0", &[&bucket])
		.await
		.unwrap()
		.get::<_, Uuid>(0);
	f.stop().await;
	assert_eq!(primary, a);
}

#[tokio::test]
async fn t09_binding_pages_are_bucket_bound_and_expire_after_configuration_change() {
	let f = support::Fixture::new().await;
	let bucket = f.bucket().await;
	data::source(&f, bucket, 0).await;
	data::source(&f, bucket, 1).await;
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources");
	let first = f.call("GET", &format!("{path}?pageSize=1"), Value::Null, &admin, None, None).await;
	assert_eq!(first.status, 200, "{}", first.raw);
	assert_eq!(first.body["items"].as_array().unwrap().len(), 1);
	assert!(first.body["bucketRevision"].as_str().is_some());
	let cursor = first.body["nextCursor"].as_str().unwrap();
	let second = f
		.call("GET", &format!("{path}?pageSize=1&cursor={cursor}"), Value::Null, &admin, None, None)
		.await;
	assert_eq!(second.status, 200);
	assert_ne!(second.body["items"][0]["sourceId"], first.body["items"][0]["sourceId"]);
	let entry = &first.body["items"][0];
	f.expect(
		"PATCH",
		&format!("{path}/{}", entry["sourceId"].as_str().unwrap()),
		json!({"scanInterval":"12h"}),
		&admin,
		entry["revision"].as_str(),
		200,
	)
	.await;
	f.expect("GET", &format!("{path}?pageSize=1&cursor={cursor}"), Value::Null, &admin, None, 409)
		.await;
	f.stop().await;
}

async fn reconcile(f: &support::Fixture, bucket: Uuid, source: Uuid) -> Value {
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources/{source}");
	let binding = f.call("GET", &path, Value::Null, &admin, None, None).await;
	assert_eq!(binding.status, 200);
	let op = f
		.call("POST", &format!("{path}/reconcile"), json!({}), &admin, binding.body["revision"].as_str(), None)
		.await;
	assert_eq!(op.status, 202, "{}", op.raw);
	let id = Uuid::parse_str(op.body["id"].as_str().unwrap()).unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(12), async {
		loop {
			let row = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT state FROM source_operation WHERE id=$1", &[&id])
				.await
				.unwrap();
			let state: String = row.get(0);
			if state != "running" {
				assert_eq!(state, "succeeded");
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("scheduled manual scan must be woken by PG notification");
	f.call("GET", &path, Value::Null, &admin, None, None).await.body
}

#[tokio::test]
async fn t09_first_baseline_is_durable_and_does_not_import_existing_keys() {
	let f = support::Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, native) = data::source(&f, bucket, 0).await;
	let key = format!("t09-baseline-{}", Uuid::new_v4());
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.body(b"already-present".to_vec().into())
		.send()
		.await
		.unwrap();
	let status = reconcile(&f, bucket, source).await;
	assert_eq!(status["observer"]["baselineReady"], true);
	assert_eq!(status["observer"]["phase"], "idle");
	let db = f.state.pool.get().await.unwrap();
	let row = db
		.query_one(
			"SELECT count(*) FROM observed_object WHERE source_id=$1 AND key_bytes=$2",
			&[&source, &key.as_bytes()],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, i64>(0), 1, "baseline keeps an exact-key observation");
	assert_eq!(
		db.query_one("SELECT count(*) FROM object_head WHERE bucket_id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"baseline must not import pre-observation history"
	);
	drop(db);
	support::lifecycle::control("stop").await;
	support::lifecycle::control("restart").await;
	let second = reconcile(&f, bucket, source).await;
	assert_eq!(second["observer"]["modeEpoch"], status["observer"]["modeEpoch"]);
	assert_eq!(second["observer"]["baselineReady"], true);
	let count = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT count(*) FROM observed_object WHERE source_id=$1 AND key_bytes=$2",
			&[&source, &key.as_bytes()],
		)
		.await
		.unwrap()
		.get::<_, i64>(0);
	native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	f.stop().await;
	assert_eq!(count, 1, "unchanged restart scan cannot duplicate the baseline");
}

#[tokio::test]
async fn t09_reconcile_is_never_claimed_as_source_diagnostics() {
	let f = support::Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, _) = data::source(&f, bucket, 0).await;
	support::lifecycle::control("stop").await;
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources/{source}");
	let binding = f.call("GET", &path, Value::Null, &admin, None, None).await;
	let before = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT count(*) FROM probe_run", &[])
		.await
		.unwrap()
		.get::<_, i64>(0);
	let op = f
		.call("POST", &format!("{path}/reconcile"), json!({}), &admin, binding.body["revision"].as_str(), None)
		.await;
	assert_eq!(op.status, 202);
	s3_hydra::sources::recovery::pending(&f.state).await.unwrap();
	let after = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT count(*) FROM probe_run", &[])
		.await
		.unwrap()
		.get::<_, i64>(0);
	f.stop().await;
	assert_eq!(
		after, before,
		"manual reconciliation must not run mutation probes or be marked succeeded by a different worker"
	);
}

#[tokio::test]
async fn t09_binding_primary_is_explicit_atomic_and_idempotent() {
	let f = support::Fixture::new().await;
	let bucket = f.bucket().await;
	let (a, _) = data::source(&f, bucket, 0).await;
	let (b, _) = data::source(&f, bucket, 1).await;
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources/{b}");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	assert_eq!(old.status, 200, "binding GET must expose a safe revisioned resource: {}", old.raw);
	assert_eq!(old.body["readPriority"], 1);
	let idem = Uuid::new_v4().to_string();
	let revision = old.body["revision"].as_str();
	let body = json!({"readPriority":0,"scanInterval":"24h"});
	let changed = f.call("PATCH", &path, body.clone(), &admin, revision, Some(&idem)).await;
	assert_eq!(changed.status, 200, "{}", changed.raw);
	assert_eq!(changed.body["readPriority"], 0);
	let retry = f.call("PATCH", &path, body, &admin, revision, Some(&idem)).await;
	assert_eq!(retry.status, 200);
	assert_eq!(retry.body, changed.body);
	let first = f.call("GET", &format!("/buckets/{bucket}/sources/{a}"), Value::Null, &admin, None, None).await;
	assert!(first.body["readPriority"].is_null(), "previous primary must become automatic");
	f.expect("PATCH", &path, json!({"observeExternal":false}), &admin, revision, 412).await;
	f.expect("PATCH", &path, json!({"readPriority":null}), &admin, changed.body["revision"].as_str(), 409)
		.await;
	let rows = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query("SELECT source_id FROM bucket_source WHERE bucket_id=$1 AND read_priority=0", &[&bucket])
		.await
		.unwrap();
	assert_eq!(rows.len(), 1);
	assert_eq!(rows[0].get::<_, Uuid>(0), b);
	assert!(!changed.raw.contains("secretAccessKey"));
	f.stop().await;
}

#[tokio::test]
async fn t09_binding_modes_manual_scan_roles_and_validation() {
	let f = support::Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, _) = data::source(&f, bucket, 0).await;
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources/{source}");
	let get = f.call("GET", &path, Value::Null, &admin, None, None).await;
	assert_eq!(get.status, 200);
	for interval in ["0s", "-1h", "0ms", "31536001s", "NaN", "1", "18446744073709551615d"] {
		f.expect("PATCH", &path, json!({"scanInterval":interval}), &admin, get.body["revision"].as_str(), 400)
			.await;
	}
	let off = f
		.call("PATCH", &path, json!({"observeExternal":false}), &admin, get.body["revision"].as_str(), None)
		.await;
	assert_eq!(off.status, 200);
	assert_eq!(off.body["observeExternal"], false);
	assert!(off.body.get("observer").is_none(), "OFF omits external observation status");
	let idem = Uuid::new_v4().to_string();
	let scan = f
		.call(
			"POST",
			&format!("{path}/reconcile"),
			json!({}),
			&admin,
			off.body["revision"].as_str(),
			Some(&idem),
		)
		.await;
	assert_eq!(scan.status, 202, "{}", scan.raw);
	assert!(
		scan.raw
			.to_ascii_lowercase()
			.contains(&format!("location: /api/v1/operations/{}", scan.body["id"].as_str().unwrap()))
	);
	let replay = f
		.call(
			"POST",
			&format!("{path}/reconcile"),
			json!({}),
			&admin,
			off.body["revision"].as_str(),
			Some(&idem),
		)
		.await;
	assert_eq!(replay.body, scan.body);
	assert!(
		replay
			.raw
			.to_ascii_lowercase()
			.contains(&format!("location: /api/v1/operations/{}", scan.body["id"].as_str().unwrap()))
	);
	let on = f
		.call("PATCH", &path, json!({"observeExternal":true}), &admin, off.body["revision"].as_str(), None)
		.await;
	assert_eq!(on.status, 200);
	assert_eq!(on.body["observer"]["modeEpoch"], "2");
	assert_eq!(
		on.body["observer"]["baselineReady"], false,
		"a new baseline is required, not a reset of the logical catalogue"
	);
	let login = Uuid::new_v4().to_string();
	let user = f
		.call(
			"POST",
			"/users",
			json!({"login":login,"displayName":"observer","password":"synthetic-readonly-p09-password","role":"read_only"}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(user.status, 201);
	let reader = f.login_as(&login, "synthetic-readonly-p09-password").await;
	f.expect("GET", &path, Value::Null, &reader, None, 200).await;
	f.expect("PATCH", &path, json!({"observeExternal":false}), &reader, on.body["revision"].as_str(), 403)
		.await;
	f.expect("POST", &format!("{path}/reconcile"), json!({}), &reader, on.body["revision"].as_str(), 403)
		.await;
	f.stop().await;
}

#[tokio::test]
async fn t09_read_without_explicit_primary_never_selects_a_random_source() {
	let f = support::Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, native) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-primary-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"primary-required".to_vec().into())
		.send()
		.await
		.unwrap();
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE bucket_source SET read_priority=NULL WHERE source_id=$1", &[&source])
		.await
		.unwrap();
	let read = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await;
	let status = read.as_ref().err().and_then(|e| e.raw_response()).map(|r| r.status().as_u16());
	native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	f.stop().await;
	assert_eq!(status, Some(503), "legacy ambiguity requires explicit primary selection");
}
