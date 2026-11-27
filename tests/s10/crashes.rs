use crate::scenario::Harness;
use crate::support::{Fixture, lifecycle::fixture_control::control};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

async fn crash_and_restart(h: &Harness, owner: usize) {
	let path = std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap();
	let before: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
	let name = format!("hydra-{owner}");
	let old = before["processes"].as_array().unwrap().iter().find(|p| p["name"] == name).unwrap()["instanceId"].clone();
	assert_eq!(control("restart", json!({"index":owner,"hard":true})).await, 200);
	let after: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
	let new = &after["processes"].as_array().unwrap().iter().find(|p| p["name"] == name).unwrap()["instanceId"];
	assert_ne!(&old, new, "new incarnation must not reuse an instance ID");
	assert_eq!(before["siteId"], after["siteId"]);
	assert_eq!(before["installationId"], after["installationId"]);
	assert_eq!(h.manifest["siteId"], after["siteId"]);
}

#[tokio::test]
async fn t10_crash_01_before_prepare() {
	let h = Harness::new(1).await;
	for owner in 0..2 {
		for kind in ["put", "delete", "complete"] {
			let target = h.target(owner, kind).await;
			let barrier = Uuid::new_v4().to_string();
			assert_eq!(
				control(
					"front/fault",
					json!({"index":owner,"fault":{"kind":"barrier","barrier":barrier,"method":target.method(),"path":format!("/{}/{}",h.bucket,target.key)}})
				)
				.await,
				200
			);
			let client = h.front(owner);
			let request = target.clone();
			let bucket = h.bucket;
			let pending = tokio::spawn(async move { request.send(&client, bucket).await });
			assert_eq!(control("front/barrier/wait", json!({"index":owner,"barrier":barrier})).await, 200);
			assert_eq!(h.count(&target.key, "operation").await, 1, "before prepare the only intent is the base PUT");
			h.independent(owner).await;
			assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
			assert_eq!(control("front/barrier/release", json!({"index":owner,"barrier":barrier})).await, 200);
			let reply = tokio::time::timeout(Duration::from_secs(5), pending).await.unwrap().unwrap();
			assert!(reply.is_err(), "the owner stays stopped until the held transport has failed");
			crash_and_restart(&h, owner).await;
			assert_eq!(h.count(&target.key, "operation").await, 1);
			assert_eq!(control("front/fault/clear", json!({"index":owner})).await, 200);
			h.cleanup_target(&target).await;
			println!(
				"p10_evidence: {}",
				json!({"pass":true,"variants":[{"id":format!("T10-CRASH-01:owner{owner}-{kind}"),"pass":true,"intents":1,"clientAck":false}]})
			);
		}
	}
	h.f.stop().await;
}

#[tokio::test]
async fn t10_crash_02_after_prepare() {
	let h = Harness::new(1).await;
	for owner in 0..2 {
		for kind in ["put", "delete", "complete"] {
			let target = h.target(owner, kind).await;
			let barrier = Uuid::new_v4().to_string();
			let mut fault = json!({"route":"A","fault":{"kind":"barrier","barrier":barrier,"method":target.method(),"path":format!("/local-a/{}",target.key)}});
			if kind == "complete" {
				fault["fault"]["queryKey"] = json!("uploadId");
			}
			assert_eq!(control("fault", fault).await, 200);
			let sdk = h.clients[owner].clone();
			let request = target.clone();
			let bucket = h.bucket;
			let pending = tokio::spawn(async move { request.send(&sdk, bucket).await });
			assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
			assert_eq!(h.count(&target.key, "operation").await, 2);
			assert_eq!(h.count(&target.key, "object_revision").await, 1);
			let old = h.sources[0]
				.1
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
			assert_eq!(old.as_ref(), b"previous-crash-object", "native mutation has not reached the backend");
			h.independent(owner).await;
			assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
			assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
			assert!(tokio::time::timeout(Duration::from_secs(5), pending).await.unwrap().unwrap().is_err());
			assert_eq!(control("restart", json!({"index":owner})).await, 200);
			assert_eq!(
				h.count(&target.key, "object_revision").await,
				1,
				"unverified physical outcome is not a logical ACK"
			);
			assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
			h.cleanup_target(&target).await;
			println!(
				"p10_evidence: {}",
				json!({"pass":true,"variants":[{"id":format!("T10-CRASH-02:owner{owner}-{kind}"),"pass":true,"intents":2,"clientAck":false,"outcome":"durable pending; no body recovery from RAM"}]})
			);
		}
	}
	h.f.stop().await;
}

#[tokio::test]
async fn t10_crash_commit_barrier_control() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	assert_eq!(control("pg-commit-gate", json!({"enabled":true})).await, 200);
	let pool = f.owner.clone();
	let writer = tokio::spawn(async move {
		pool.get()
			.await
			.unwrap()
			.execute("UPDATE virtual_bucket SET client_name='causal-local-commit' WHERE id=$1", &[&bucket])
			.await
	});
	let observed = tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			let waiting: bool = f
				.owner
				.get()
				.await
				.unwrap()
				.query_one("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND usename=current_user AND wait_event='SyncRep' AND query LIKE '%causal-local-commit%')", &[])
				.await
				.unwrap()
				.get(0);
			if waiting {
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await;
	let pending = !writer.is_finished();
	let disabled = control("pg-commit-gate", json!({"enabled":false})).await;
	assert_eq!(disabled, 200, "fixture must release the missing-standby gate");
	writer.await.unwrap().unwrap();
	let visible: bool = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT client_name='causal-local-commit' FROM virtual_bucket WHERE id=$1", &[&bucket])
		.await
		.unwrap()
		.get(0);
	assert!(
		observed.is_ok() && pending && visible,
		"SyncRep proves locally flushed commit before acknowledgement; MVCC visibility follows release"
	);
	f.stop().await;
}
