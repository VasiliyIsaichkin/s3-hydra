use super::{fixture_control::control, reconcile, support::Database};
use s3_hydra::{recovery::worker::Worker, sources::Native};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn p13_rejoin_repeated_cursor_and_corrupt_xml_never_complete_a_walk_or_infer_a_delete() {
	for failure in ["cursor", "corrupt"] {
		reconcile::native_reconciliation(reconcile::Case::failed(failure)).await;
	}
}

#[tokio::test]
async fn p13_rejoin_throttle_and_forbidden_preserve_pending_and_adjust_pacing() {
	for failure in ["403", "429", "503"] {
		reconcile::native_reconciliation(reconcile::Case::failed(failure)).await;
	}
}

pub(super) async fn inject(worker: &Worker, db: &Database, operation: Uuid, source: Uuid, native: &Native, failure: &str) {
	worker.pending().await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one(
			"SELECT state FROM hydra.recovery_binding_scan WHERE operation_id=$1 AND source_id=$2",
			&[&operation, &source]
		)
		.await
		.unwrap()
		.get::<_, String>(0),
		"running"
	);
	drop(c);
	if failure == "cursor" {
		let page = native
			.client
			.list_objects_v2()
			.bucket(&native.descriptor.bucket)
			.max_keys(1)
			.send()
			.await
			.unwrap();
		assert_eq!(page.is_truncated(), Some(true), "a real truncated native response seeds the proxy cache");
	}
	let fault = match failure {
		"cursor" => json!({"kind":"stale-list"}),
		"corrupt" => json!({"kind":"corrupt-response"}),
		"403" => json!({"kind":"status","status":403}),
		status => json!({"kind":"status","status":status.parse::<u16>().unwrap(),"retryAfter":"1","errorCode":"SlowDown"}),
	};
	let mut fault = fault.as_object().unwrap().clone();
	fault.insert("method".into(), json!("GET"));
	fault.insert("queryKey".into(), json!("list-type"));
	assert_eq!(control("fault", json!({"route":"A","fault":fault.clone()})).await, 200);
	if failure == "cursor" {
		worker.pending().await.unwrap();
		assert_eq!(control("fault", json!({"route":"A","fault":fault})).await, 200);
	}
	worker.pending().await.expect("per-binding failure must remain durable");
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get::<_, String>(0),
		"reconcile"
	);
	assert!(
		c.query_one(
			"SELECT safe_error IS NOT NULL AND state<>'complete' FROM hydra.recovery_binding_scan WHERE operation_id=$1 AND source_id=$2",
			&[&operation, &source]
		)
		.await
		.unwrap()
		.get::<_, bool>(0)
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM object_head", &[]).await.unwrap().get::<_, i64>(0),
		0,
		"an incomplete OFF walk cannot invent objects or deletes"
	);
	assert_eq!(
		c.query_one(
			"SELECT count(*) FROM capability_evidence WHERE source_id=$1 AND state='unsupported'",
			&[&source]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		0,
		"network, malformed XML and 403 are not proof of unsupported API"
	);
	if matches!(failure, "429" | "503") {
		assert!(
			c.query_one(
				"SELECT strikes>0 AND retry_at>clock_timestamp() AND max_parallel<32 FROM source_backpressure WHERE source_id=$1",
				&[&source]
			)
			.await
			.unwrap()
			.get::<_, bool>(0),
			"throttling must reduce dispatch, not just change status text"
		);
	}
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	c.execute(
		"UPDATE hydra.recovery_binding_scan SET next_attempt_at=clock_timestamp() WHERE operation_id=$1",
		&[&operation],
	)
	.await
	.unwrap();
	c.execute("UPDATE observation_checkpoint SET next_run_at=clock_timestamp() WHERE source_id=$1", &[&source])
		.await
		.unwrap();
}
