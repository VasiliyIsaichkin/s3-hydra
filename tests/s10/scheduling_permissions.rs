use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
};
use s3_hydra::sources::{journal::Journal, probe::Probe};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

async fn blocked(h: &Harness, key: &str) -> bool {
	h.f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM repair_job j JOIN object_head h ON h.head_revision_id=j.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND j.destination_source_id=$3 AND j.state='blocked' AND j.blocked_reason='permissions')",&[&h.bucket,&key.as_bytes(),&h.sources[1].0]).await.unwrap().get(0)
}

#[tokio::test]
async fn t10_sched_04_poison_permissions_and_stale_generation() {
	let h = Harness::new(2).await;
	let target = h.target(0, "put").await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"status","status":403,"method":"PUT","path":format!("/local-b/{}",target.key)}})
		)
		.await,
		200
	);
	target.send(&h.clients[0], h.bucket).await.unwrap();
	tokio::time::timeout(Duration::from_secs(6), async {
		while !blocked(&h, &target.key).await {
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	let other = h.target(1, "put").await;
	other.send(&h.clients[1], h.bucket).await.unwrap();
	h.wait_copies(&other.key, 2).await;
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE repair_job SET next_attempt_at=clock_timestamp()-interval '1 day' WHERE destination_source_id=$1 AND state='blocked'",
			&[&h.sources[1].0],
		)
		.await
		.unwrap();
	h.sources[1]
		.1
		.client
		.get_object()
		.bucket("local-b")
		.key(&other.key)
		.send()
		.await
		.unwrap()
		.body
		.collect()
		.await
		.unwrap();
	assert!(
		blocked(&h, &target.key).await,
		"timer and a successful neighboring IO are not renewed permission evidence"
	);
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-SCHED-04:poison-fairness","pass":true,"neighborReplicas":2,"deniedJobStillBlocked":true}]})
	);
	let journal = Journal::start(h.f.state.pool.clone(), h.sources[1].0, 0, 0).await.unwrap();
	let mut probe = Probe {
		native: &h.sources[1].1,
		journal: &journal,
		evidence: Vec::new(),
	};
	let check = probe.key().await.unwrap();
	probe.put(&check, b"renewed-actual-control".to_vec(), None, false).await.unwrap();
	assert_eq!(probe.get(&check, None).await.unwrap().0, b"renewed-actual-control");
	assert_eq!(
		h.sources[1]
			.1
			.client
			.head_object()
			.bucket("local-b")
			.key(&check)
			.send()
			.await
			.unwrap()
			.content_length(),
		Some(22)
	);
	probe
		.record(
			"PutGetHead",
			"basic",
			"supported",
			"functional_positive",
			"Actual renewed PUT/GET/HEAD; not timer/neighbor evidence",
		)
		.await
		.unwrap();
	probe.cleanup().await.unwrap();
	h.wait_copies(&target.key, 2).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-SCHED-04:permissions-block","pass":true,"restoration":"fresh actual functional control","replicas":2}]})
	);
	let barrier = Uuid::new_v4().to_string();
	let path = format!("/local-b/{}", other.key);
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"status","status":503,"errorCode":"SlowDown","barrier":barrier,"method":"PUT","path":path}})
		)
		.await,
		200
	);
	h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(&other.key)
		.body(b"old-generation-secondary-write".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(control("barrier/wait", json!({"route":"B","barrier":barrier})).await, 200);
	let operation = h.operation(&other.key).await.unwrap();
	let credential: Uuid =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT credential_id FROM source_connection WHERE id=$1", &[&h.sources[0].0])
			.await
			.unwrap()
			.get(0);
	let admin = h.f.login().await;
	let path = format!("/credentials/{credential}");
	let old = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
	let reply =
		h.f.call(
			"PATCH",
			&path,
			json!({"keyPair":{"accessKeyId":std::env::var("HYDRA_DATA_SOURCE_ACCESS").unwrap(),"secretAccessKey":std::env::var("HYDRA_DATA_SOURCE_SECRET").unwrap()}}),
			&admin,
			old.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(reply.status, 202);
	tokio::time::timeout(Duration::from_secs(20),async {loop {
		let applied:bool=h.f.state.pool.get().await.unwrap().query_one("SELECT c.generation>0 AND c.applied_generation=c.generation AND s.applied_credential_generation=c.generation FROM backend_credential c JOIN source_connection s ON s.credential_id=c.profile_id WHERE s.id=$1",&[&h.sources[0].0]).await.unwrap().get(0);
		if applied{break;}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	let held:bool=h.f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt WHERE operation_id=$1 AND source_id=$2 AND request_phase='publish_dispatched' AND credential_generation=0 AND worker_lease_until>clock_timestamp())",&[&operation,&h.sources[1].0]).await.unwrap().get(0);
	assert!(held);
	let before: i64 =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT COALESCE(sum(calls),0)::bigint FROM public.pg_stat_statements WHERE query LIKE 'INSERT INTO source_backpressure AS p%'",
				&[],
			)
			.await
			.unwrap()
			.get(0);
	assert_eq!(control("barrier/release", json!({"route":"B","barrier":barrier})).await, 200);
	tokio::time::timeout(Duration::from_secs(4), async {
		loop {
			let calls: i64 =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT COALESCE(sum(calls),0)::bigint FROM public.pg_stat_statements WHERE query LIKE 'INSERT INTO source_backpressure AS p%'",
						&[],
					)
					.await
					.unwrap()
					.get(0);
			if calls > before {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("the actual old-generation connector must submit its feedback after rotation");
	for client in &h.clients {
		assert_eq!(
			client
				.get_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.send()
				.await
				.unwrap()
				.body
				.collect()
				.await
				.unwrap()
				.into_bytes()
				.as_ref(),
			target.bytes
		);
	}
	let poisoned:bool=h.f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM source_backpressure p JOIN source_connection s ON s.id=p.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE p.source_id=$1 AND p.credential_generation=c.generation AND p.strikes>0)",&[&h.sources[1].0]).await.unwrap().get(0);
	assert!(!poisoned);
	let events = control_json("events", json!({"route":"B"})).await;
	assert!(
		events
			.as_array()
			.unwrap()
			.iter()
			.any(|e| e["event"] == "controlled_xml_error" && e["code"] == "SlowDown")
	);
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-SCHED-04:new-generation","pass":true,"oldInflightFeedbackIgnoredForNewCredentials":true,"actualRotationApplied":true}]})
	);
	h.cleanup_target(&target).await;
	h.cleanup_target(&other).await;
	h.f.stop().await;
}
