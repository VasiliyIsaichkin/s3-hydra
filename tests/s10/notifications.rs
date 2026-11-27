use crate::{scenario::Harness, support::lifecycle::fixture_control::control, versioned};
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use uuid::Uuid;

async fn reconcile(h: &Harness, source: Uuid) -> Uuid {
	let admin = h.f.login().await;
	let path = format!("/buckets/{}/sources/{source}", h.bucket);
	let old = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
	let reply =
		h.f.call("POST", &format!("{path}/reconcile"), json!({}), &admin, old.body["revision"].as_str(), None)
			.await;
	assert_eq!(reply.status, 202);
	Uuid::parse_str(reply.body["id"].as_str().unwrap()).unwrap()
}
async fn complete(h: &Harness, id: Uuid, budget: Duration) {
	tokio::time::timeout(budget, async {
		loop {
			let state: String =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one("SELECT state FROM source_operation WHERE id=$1", &[&id])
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
	.expect("durable observer work must recover despite a lost notification");
}

#[tokio::test]
async fn t10_work_05_lost_notify_has_fallback_and_listener_reconnects() {
	let h = Harness::new(0).await;
	let sources = Box::pin(versioned::unversioned_sources(&h.f, h.bucket)).await;
	assert_eq!(control("stop", json!({"index":0,"hard":true})).await, 200);
	let listeners =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query(
				"SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND usename='hydra_runtime' AND query LIKE 'LISTEN hydra_observer;%';",
				&[],
			)
			.await
			.unwrap();
	assert_eq!(listeners.len(), 1, "only the surviving process must own a LISTEN connection");
	let old: i32 = listeners[0].get(0);
	let terminated: bool =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT pg_terminate_backend($1,1000)", &[&old])
			.await
			.unwrap()
			.get(0);
	assert!(terminated);
	let start = Instant::now();
	let first = reconcile(&h, sources[0].0).await;
	complete(&h, first, Duration::from_secs(38)).await;
	let fallback_ms = start.elapsed().as_millis();
	let replacement = tokio::time::timeout(Duration::from_secs(38), async {
		loop {
			let row =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_opt(
						"SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND usename='hydra_runtime' AND query LIKE 'LISTEN hydra_observer;%' AND pid<>$1",
						&[&old],
					)
					.await
					.unwrap();
			if let Some(row) = row {
				break row.get::<_, i32>(0);
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	})
	.await
	.unwrap();
	let next = Instant::now();
	let second = reconcile(&h, sources[0].0).await;
	complete(&h, second, Duration::from_secs(5)).await;
	versioned::cleanup(&sources).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-WORK-05:notify-disconnect","pass":true,"terminatedListenerPid":old,"durableOperationId":first,"fallbackMs":fallback_ms},{"id":"T10-WORK-05:fallback-reconnect","pass":true,"newListenerPid":replacement,"secondOperationId":second,"notifiedCompletionMs":next.elapsed().as_millis()}]})
	);
	h.f.stop().await;
}
