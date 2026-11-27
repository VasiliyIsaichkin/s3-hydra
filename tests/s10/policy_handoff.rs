use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t10_work_04_native_policy_dispatch_and_readback_handoff() {
	for readback in [false, true] {
		policy_case(readback).await;
	}
}

async fn policy_case(readback: bool) {
	let h = Harness::new(1).await;
	let source = h.sources[0].0;
	assert_eq!(control("policy-fixture", json!({"route":"A","enabled":true})).await, 200);
	let journal = s3_hydra::sources::journal::Journal::start(h.f.state.pool.clone(), source, 0, 0).await.unwrap();
	let mut probe = s3_hydra::sources::probe::Probe {
		native: &h.sources[0].1,
		journal: &journal,
		evidence: Vec::new(),
	};
	probe.read_native_policies().await.unwrap();
	probe.cleanup().await.unwrap();
	assert_eq!(control("stop", json!({"index":1,"hard":true})).await, 200);
	let admin = h.f.login().await;
	let path = format!("/buckets/{}/policy", h.bucket);
	let old = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
	let barrier = Uuid::new_v4().to_string();
	let native_path = "/local-a/";
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"delay","delayMs":0,"method":"GET","queryKey":"cors","path":native_path}})
		)
		.await,
		200
	);
	let _ = h.sources[0].1.client.get_bucket_cors().bucket("local-a").send().await;
	let path_control = control_json("stats", json!({"route":"A"})).await;
	assert_eq!(
		path_control["watchedPaths"][native_path]["GET"], 1,
		"bucket-level SDK path must be proved before arming the mutation barrier"
	);
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"response-barrier","method":"PUT","queryKey":"cors","path":native_path,"barrier":barrier}})
		)
		.await,
		200
	);
	assert_eq!(
		h.f.call(
			"PATCH",
			&path,
			json!({"nativeSettings":{"cors":{"rules":[{"allowedOrigins":["https://example.invalid"],"allowedMethods":["GET"]}]}}}),
			&admin,
			old.body["revision"].as_str(),
			None
		)
		.await
		.status,
		202
	);
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
	let attempt: Uuid =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT id FROM native_policy_attempt WHERE bucket_id=$1 AND source_id=$2 AND field='cors' AND state='dispatched'",
				&[&h.bucket, &source],
			)
			.await
			.unwrap()
			.get(0);
	let first_stats = control_json("stats", json!({"route":"A"})).await;
	assert_eq!(first_stats["watchedPaths"][native_path]["PUT"], 1);
	let active_barrier = if readback {
		let mut db = h.f.owner.get().await.unwrap();
		let tx = db.transaction().await.unwrap();
		tx.query_one("SELECT id FROM native_policy_attempt WHERE id=$1 FOR UPDATE", &[&attempt])
			.await
			.unwrap();
		assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
		assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
		let next = Uuid::new_v4().to_string();
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"response-barrier","method":"GET","queryKey":"cors","path":native_path,"barrier":next}})
			)
			.await,
			200
		);
		tx.rollback().await.unwrap();
		drop(db);
		assert_eq!(control("barrier/wait", json!({"route":"A","barrier":next})).await, 200);
		let receipt: String =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT state FROM native_policy_attempt WHERE id=$1", &[&attempt])
				.await
				.unwrap()
				.get(0);
		assert_eq!(receipt, "succeeded");
		next
	} else {
		barrier
	};
	let before =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT desired_revision,lease_token,lease_owner FROM native_policy_application WHERE bucket_id=$1 AND source_id=$2",
				&[&h.bucket, &source],
			)
			.await
			.unwrap();
	let revision: Uuid = before.get(0);
	let token: i64 = before.get(1);
	let owner: Uuid = before.get(2);
	assert_eq!(control("stop", json!({"index":0,"hard":true})).await, 200);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":active_barrier})).await, 200);
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE native_policy_application SET lease_until=clock_timestamp()-interval '1 second' WHERE bucket_id=$1 AND source_id=$2 AND lease_owner=$3",
			&[&h.bucket, &source, &owner],
		)
		.await
		.unwrap();
	assert_eq!(control("restart", json!({"index":1})).await, 200);
	h.f.state.pool.get().await.unwrap().batch_execute("NOTIFY hydra_native_policy").await.unwrap();
	let expected = if readback { "applied" } else { "blocked" };
	tokio::time::timeout(Duration::from_secs(10), async {
		loop {
			let state: String =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT state FROM native_policy_application WHERE bucket_id=$1 AND source_id=$2",
						&[&h.bucket, &source],
					)
					.await
					.unwrap()
					.get(0);
			if state == expected {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	let after =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT desired_revision,lease_token,last_error,applied_revision FROM native_policy_application WHERE bucket_id=$1 AND source_id=$2",
				&[&h.bucket, &source],
			)
			.await
			.unwrap();
	assert_eq!(after.get::<_, Uuid>(0), revision);
	assert!(after.get::<_, i64>(1) > token);
	if readback {
		assert_eq!(after.get::<_, Option<Uuid>>(3), Some(revision));
		let stats = control_json("stats", json!({"route":"A"})).await;
		assert_eq!(
			stats["watchedPaths"][native_path]["PUT"].as_u64().unwrap_or(0),
			0,
			"known receipt must avoid another configuration mutation"
		);
	} else {
		assert_eq!(after.get::<_, Option<String>>(2).as_deref(), Some("NativePolicyOutcomeUnknown"));
		let count: i64 =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT count(*) FROM native_policy_attempt WHERE bucket_id=$1 AND source_id=$2 AND field='cors'",
					&[&h.bucket, &source],
				)
				.await
				.unwrap()
				.get(0);
		assert_eq!(count, 1, "matching readback does not prove a dispatched policy request ended");
	}
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	assert_eq!(control("policy-fixture", json!({"route":"A","enabled":false})).await, 200);
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":format!("T10-WORK-04:policy-{}",if readback{"readback"}else{"dispatch"}),"pass":true,"desiredRevision":revision,"oldToken":token,"newToken":after.get::<_,i64>(1),"state":expected,"firstMutationCount":1,"controlledCorsFixture":true,"unknownResolvedByHarness":false}]})
	);
	h.f.stop().await;
}
