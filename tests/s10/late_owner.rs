use crate::{
	scenario::{Harness, Mutation},
	support::lifecycle::fixture_control::{control, control_json},
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use s3_hydra::{
	objects::{ObjectService, state},
	state::database::Pools,
};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

pub async fn effect(route: &str, barrier: &str) -> u16 {
	tokio::time::timeout(Duration::from_secs(10), async {
		loop {
			let events = control_json("events", json!({"route":route})).await;
			if let Some(e) = events
				.as_array()
				.unwrap()
				.iter()
				.find(|e| e["event"] == "late_backend_completed" && e["barrier"] == barrier)
			{
				break e["status"].as_u64().unwrap() as u16;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("the detached owned request must have an actual terminal backend response")
}

pub async fn stale_authority(h: &Harness, operation: Uuid, old_owner: Uuid) -> Value {
	let initial=h.f.state.pool.get().await.unwrap().query_one("SELECT l.token,m.id FROM object_lease l JOIN mutation_attempt m ON m.operation_id=l.operation_id WHERE l.operation_id=$1 AND m.request_phase='publish_dispatched' ORDER BY m.id LIMIT 1",&[&operation]).await.unwrap();
	let old_token: i64 = initial.get(0);
	let attempt: Uuid = initial.get(1);
	let db = h.f.state.pool.get().await.unwrap();
	db.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id=$1",
		&[&operation],
	)
	.await
	.unwrap();
	db.execute(
		"UPDATE mutation_attempt SET verify_until=clock_timestamp()-interval '1 second' WHERE operation_id=$1 AND verify_until IS NOT NULL",
		&[&operation],
	)
	.await
	.unwrap();
	drop(db);
	let current = tokio::time::timeout(Duration::from_secs(6), async {
		loop {
			let row =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one("SELECT owner_instance,token FROM object_lease WHERE operation_id=$1", &[&operation])
					.await
					.unwrap();
			if row.get::<_, Uuid>(0) != old_owner && row.get::<_, i64>(1) > old_token {
				break (row.get::<_, Uuid>(0), row.get::<_, i64>(1));
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("surviving service must claim the expired PG lease");
	let source = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap();
	let mut config = s3_hydra::runtime::config::Config::parse(&source).unwrap();
	config.instance_id = old_owner;
	let old = ObjectService::new(
		h.f.state.clone(),
		Pools::new(&config.database, h.f.config.postgres_dsn.as_ref().unwrap()).unwrap(),
		&config,
	);
	assert_eq!(
		state::phase(&old, attempt, "publish_armed", None).await.unwrap_err().code().as_str(),
		"OperationAborted"
	);
	let after=h.f.state.pool.get().await.unwrap().query_one("SELECT l.owner_instance,l.token,m.request_phase FROM object_lease l JOIN mutation_attempt m ON m.operation_id=l.operation_id WHERE l.operation_id=$1 AND m.id=$2",&[&operation,&attempt]).await.unwrap();
	assert_eq!((after.get::<_, Uuid>(0), after.get::<_, i64>(1)), current);
	assert_eq!(after.get::<_, String>(2), "publish_dispatched");
	json!({"oldOwner":old_owner,"oldToken":old_token,"currentOwner":current.0,"currentToken":current.1,"oldMutableAuthority":"OperationAborted","transportReceiptAuthority":"immutable terminal evidence is separate from permission to publish"})
}

pub fn owner_id(h: &Harness, owner: usize) -> Uuid {
	Uuid::parse_str(
		h.manifest["processes"]
			.as_array()
			.unwrap()
			.iter()
			.find(|p| p["name"] == format!("hydra-{owner}"))
			.unwrap()["instanceId"]
			.as_str()
			.unwrap(),
	)
	.unwrap()
}

pub async fn blocked(h: &Harness, target: &Mutation, peer: usize) {
	assert_eq!(
		h.clients[peer]
			.put_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.body(b"unsafe successor".to_vec().into())
			.send()
			.await
			.unwrap_err()
			.code(),
		Some("OperationAborted")
	);
}

#[tokio::test]
async fn t10_late_01_put_physical_effect_is_separate_from_pg_authority() {
	for variant in ["guarded", "weak", "aba", "ignored-condition"] {
		let mut owners = Vec::new();
		for owner in 0..2 {
			let h = Harness::new(1).await;
			let target = h.target(owner, "put").await;
			let old_owner = owner_id(&h, owner);
			let etag = h.clients[owner]
				.head_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.send()
				.await
				.unwrap()
				.e_tag
				.unwrap();
			let barrier = Uuid::new_v4().to_string();
			let path = format!("/local-a/{}", target.key);
			assert_eq!(control("fault",json!({"route":"A","fault":{"kind":"buffered-late","barrier":barrier,"method":"PUT","path":path,"ignoreDestinationCondition":variant=="ignored-condition"}})).await,200);
			let request = h.clients[owner]
				.put_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.set_if_match((variant != "weak").then_some(etag))
				.body(target.bytes.clone().into());
			let pending = tokio::spawn(async move { request.send().await.is_ok() });
			assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
			let operation = h.operation(&target.key).await.unwrap();
			assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
			assert!(!pending.await.unwrap());
			let authority = stale_authority(&h, operation, old_owner).await;
			blocked(&h, &target, 1 - owner).await;
			h.independent(owner).await;
			let native = &h.sources[0].1;
			native
				.client
				.put_object()
				.bucket("local-a")
				.key(&target.key)
				.body(b"new-external-state".to_vec().into())
				.send()
				.await
				.unwrap();
			if variant == "aba" {
				native
					.client
					.put_object()
					.bucket("local-a")
					.key(&target.key)
					.body(b"previous-crash-object".to_vec().into())
					.send()
					.await
					.unwrap();
			}
			assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
			let status = effect("A", &barrier).await;
			assert_eq!(status, if variant == "guarded" { 412 } else { 200 });
			let bytes = native
				.client
				.get_object()
				.bucket("local-a")
				.key(&target.key)
				.send()
				.await
				.unwrap()
				.body
				.collect()
				.await
				.unwrap()
				.into_bytes();
			assert_eq!(
				bytes.as_ref(),
				if variant == "guarded" {
					b"new-external-state".as_slice()
				} else {
					target.bytes.as_slice()
				}
			);
			assert_eq!(h.count(&target.key, "object_revision").await, 1);
			assert!(
				h.clients[1 - owner]
					.get_object()
					.bucket(h.bucket.to_string())
					.key(&target.key)
					.send()
					.await
					.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 503))
			);
			blocked(&h, &target, 1 - owner).await;
			if variant == "ignored-condition" {
				let events = control_json("events", json!({"route":"A"})).await;
				assert!(events.as_array().unwrap().iter().any(|e| e["event"] == "condition_ignored_with_valid_resign"));
			}
			owners.push(json!({"owner":owner,"operation":operation,"authority":authority,"physicalHttpStatus":status,"clientAck":false,"lateEffect":variant!="guarded","logicalRevisions":1}));
			h.cleanup_target(&target).await;
			h.f.stop().await;
		}
		println!(
			"p10_evidence: {}",
			json!({"pass":true,"variants":[{"id":format!("T10-LATE-01:{variant}"),"pass":true,"owners":owners,"outcome":"durable unknown; harness cleanup is not service resolution"}]})
		);
	}
}

#[tokio::test]
async fn t10_late_03_complete_abort_race_and_condition_limits() {
	for variant in ["complete", "abort-race", "ignored-condition", "aba"] {
		let mut owners = Vec::new();
		for owner in 0..2 {
			let h = Harness::new(1).await;
			h.multipart_controls().await;
			let target = h.target(owner, "complete").await;
			let old_owner = owner_id(&h, owner);
			let etag = h.clients[owner]
				.head_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.send()
				.await
				.unwrap()
				.e_tag
				.unwrap();
			let barrier = Uuid::new_v4().to_string();
			let path = format!("/local-a/{}", target.key);
			assert_eq!(control("fault",json!({"route":"A","fault":{"kind":"buffered-late","barrier":barrier,"method":"POST","path":path,"queryKey":"uploadId","ignoreDestinationCondition":variant=="ignored-condition"}})).await,200);
			let request = h.clients[owner]
				.complete_multipart_upload()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.upload_id(target.upload.as_ref().unwrap())
				.multipart_upload(target.parts.clone().unwrap())
				.set_if_match(matches!(variant, "aba" | "ignored-condition").then_some(etag));
			let pending = tokio::spawn(async move { request.send().await.is_ok() });
			assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
			let operation = h.operation(&target.key).await.unwrap();
			assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
			assert!(!pending.await.unwrap());
			let authority = stale_authority(&h, operation, old_owner).await;
			assert_eq!(
				h.clients[1 - owner]
					.abort_multipart_upload()
					.bucket(h.bucket.to_string())
					.key(&target.key)
					.upload_id(target.upload.as_ref().unwrap())
					.send()
					.await
					.unwrap_err()
					.code(),
				Some("OperationAborted")
			);
			blocked(&h, &target, 1 - owner).await;
			h.independent(owner).await;
			if matches!(variant, "aba" | "ignored-condition") {
				h.sources[0]
					.1
					.client
					.put_object()
					.bucket("local-a")
					.key(&target.key)
					.body(b"new-external-state".to_vec().into())
					.send()
					.await
					.unwrap();
				if variant == "aba" {
					h.sources[0]
						.1
						.client
						.put_object()
						.bucket("local-a")
						.key(&target.key)
						.body(b"previous-crash-object".to_vec().into())
						.send()
						.await
						.unwrap();
				}
			}
			assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
			assert_eq!(effect("A", &barrier).await, 200);
			let native = &h.sources[0].1;
			assert_eq!(
				native
					.client
					.get_object()
					.bucket("local-a")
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
			let before = control_json("stats", json!({"route":"A"})).await;
			assert!(target.send(&h.clients[1 - owner], h.bucket).await.is_err());
			let after = control_json("stats", json!({"route":"A"})).await;
			assert_eq!(before["operations"]["complete"], after["operations"]["complete"]);
			assert_eq!(h.count(&target.key, "object_revision").await, 1);
			owners.push(json!({"owner":owner,"operation":operation,"authority":authority,"clientAck":false,"abort":"OperationAborted","repeatNativeComplete":0,"lateNativeEffect":true}));
			h.cleanup_target(&target).await;
			h.f.stop().await;
		}
		println!(
			"p10_evidence: {}",
			json!({"pass":true,"variants":[{"id":format!("T10-LATE-03:{variant}"),"pass":true,"owners":owners,"outcome":"durable unknown; no blind Complete replay"}]})
		);
	}
}
