use super::{
	control::{control, control_json},
	data,
	support::Fixture,
};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

async fn enqueue(f: &Fixture, bucket: Uuid, source: Uuid) -> Uuid {
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources/{source}");
	let binding = f.call("GET", &path, Value::Null, &admin, None, None).await;
	let op = f
		.call("POST", &format!("{path}/reconcile"), json!({}), &admin, binding.body["revision"].as_str(), None)
		.await;
	assert_eq!(op.status, 202);
	Uuid::parse_str(op.body["id"].as_str().unwrap()).unwrap()
}

async fn complete(f: &Fixture, op: Uuid) {
	tokio::time::timeout(Duration::from_secs(12), async {
		loop {
			let state = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT state FROM source_operation WHERE id=$1", &[&op])
				.await
				.unwrap()
				.get::<_, String>(0);
			if state != "running" {
				assert_eq!(state, "succeeded");
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
}

#[tokio::test]
async fn t09_expired_observer_is_taken_over_and_late_list_cannot_change_checkpoint() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, _) = data::source(&f, bucket, 0).await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"barrier","barrier":"t09-old-scan","method":"GET","queryKey":"list-type"}})
		)
		.await,
		200
	);
	let op = enqueue(&f, bucket, source).await;
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"t09-old-scan"})).await, 200);
	let db = f.state.pool.get().await.unwrap();
	let row = db
		.query_one("SELECT lease_token,lease_owner FROM observation_checkpoint WHERE source_id=$1", &[&source])
		.await
		.unwrap();
	let old_token: i64 = row.get(0);
	let owner: Uuid = row.get(1);
	let path = std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap();
	let manifest: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
	let process = manifest["processes"]
		.as_array()
		.unwrap()
		.iter()
		.find(|p| p["instanceId"].as_str() == Some(owner.to_string().as_str()))
		.unwrap();
	let log = std::path::Path::new(&path)
		.parent()
		.unwrap()
		.join(format!("{}.log", process["name"].as_str().unwrap()));
	db.execute(
		"UPDATE observation_checkpoint SET lease_until=clock_timestamp()-interval '1 millisecond' WHERE source_id=$1",
		&[&source],
	)
	.await
	.unwrap();
	db.execute("SELECT pg_notify('hydra_observer','takeover')", &[]).await.unwrap();
	drop(db);
	complete(&f, op).await;
	let before = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT lease_token,last_success::text FROM observation_checkpoint WHERE source_id=$1",
			&[&source],
		)
		.await
		.unwrap();
	assert!(before.get::<_, i64>(0) > old_token);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"t09-old-scan"})).await, 200);
	tokio::time::timeout(Duration::from_secs(6), async {
		loop {
			let text = std::fs::read_to_string(&log).unwrap();
			if text
				.lines()
				.filter_map(|l| serde_json::from_str::<Value>(l).ok())
				.any(|e| e["event"] == "observation_page_finished" && e["sourceId"] == source.to_string() && e["leaseToken"] == old_token)
			{
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("the late worker must finish and expose a safe page result");
	let after = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT lease_token,last_success::text FROM observation_checkpoint WHERE source_id=$1",
			&[&source],
		)
		.await
		.unwrap();
	assert_eq!(after.get::<_, i64>(0), before.get::<_, i64>(0));
	assert_eq!(after.get::<_, String>(1), before.get::<_, String>(1));
	f.stop().await;
}

#[tokio::test]
async fn t09_list_failures_do_not_advance_baseline_or_change_capabilities() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, _) = data::source(&f, bucket, 0).await;
	for status in [403, 429, 503] {
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"status","status":status,"method":"GET","queryKey":"list-type"}})
			)
			.await,
			200
		);
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.execute(
				"UPDATE observation_checkpoint SET phase='idle',next_run_at=clock_timestamp() WHERE source_id=$1",
				&[&source],
			)
			.await
			.unwrap();
		let op = enqueue(&f, bucket, source).await;
		tokio::time::timeout(Duration::from_secs(8), async {
			loop {
				let phase = f
					.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one("SELECT phase FROM observation_checkpoint WHERE source_id=$1", &[&source])
					.await
					.unwrap()
					.get::<_, String>(0);
				if phase == "failed" {
					break;
				}
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.unwrap();
		let db = f.state.pool.get().await.unwrap();
		let row = db
			.query_one(
				"SELECT baseline_epoch,last_success IS NULL,pages FROM observation_checkpoint WHERE source_id=$1",
				&[&source],
			)
			.await
			.unwrap();
		assert_eq!(row.get::<_, Option<i64>>(0), None);
		assert!(row.get::<_, bool>(1));
		assert_eq!(row.get::<_, i64>(2), 0);
		assert_eq!(
			db.query_one(
				"SELECT state FROM capability_evidence WHERE source_id=$1 AND feature='basic' AND operation='PutGetHead'",
				&[&source]
			)
			.await
			.unwrap()
			.get::<_, String>(0),
			"supported"
		);
		// Controlled fixture clock acceleration, not a production retry bypass.
		if status != 503 {
			db.execute("UPDATE observation_checkpoint SET next_run_at=clock_timestamp() WHERE source_id=$1", &[&source])
				.await
				.unwrap();
		}
		assert_eq!(
			db.query_one("SELECT state FROM source_operation WHERE id=$1", &[&op])
				.await
				.unwrap()
				.get::<_, String>(0),
			"running"
		);
	}
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	let stats = control_json("stats", json!({"route":"A"})).await;
	assert!(stats["requests"].as_u64().unwrap() > 0);
	f.stop().await;
}
