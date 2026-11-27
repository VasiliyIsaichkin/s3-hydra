use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json, tcp},
};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t10_work_01_distinct_processes_progress_while_one_job_waits() {
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let count = manifest["ports"]["hydra"].as_array().unwrap().len();
	for index in 0..count {
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	}
	assert_eq!(
		control("configure-runtime", json!({"build":"debug","listPerSecond":1,"workerLimit":1})).await,
		200
	);
	for index in 0..count {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	let h = Harness::new(2).await;
	let mut targets = Vec::new();
	for _ in 0..2 {
		targets.push(h.target(0, "put").await);
	}
	for index in 1..count {
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	}
	tcp("edge-B", false).await;
	for target in &targets {
		target.send(&h.clients[0], h.bucket).await.unwrap();
		tokio::time::timeout(Duration::from_secs(5),async{loop{
			let terminal:bool=h.f.state.pool.get().await.unwrap().query_one("SELECT NOT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3 AND m.request_phase IN ('publish_armed','publish_dispatched','native_completed','create_dispatched','staging'))",&[&h.bucket,&target.key.as_bytes(),&h.sources[1].0]).await.unwrap().get(0);
			if terminal{break;}tokio::time::sleep(Duration::from_millis(20)).await;
		}}).await.unwrap();
	}
	assert_eq!(control("stop", json!({"index":0,"hard":true})).await, 200);
	let db = h.f.state.pool.get().await.unwrap();
	let exact_keys: Vec<Vec<u8>> = targets.iter().map(|t| t.key.as_bytes().to_vec()).collect();
	db.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE bucket_id=$1 AND key_bytes=ANY($2)",
		&[&h.bucket, &exact_keys],
	)
	.await
	.unwrap();
	db.execute("UPDATE repair_job j SET state='ready',next_attempt_at=clock_timestamp()+interval '1 day',lease_owner=NULL,lease_until=NULL FROM object_revision r WHERE r.id=j.revision_id AND r.bucket_id=$1 AND j.state IN ('ready','leased')",&[&h.bucket]).await.unwrap();
	let mut ids = Vec::new();
	for target in &targets {
		ids.push(db.query_one("SELECT j.id FROM repair_job j JOIN object_head h ON h.head_revision_id=j.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND j.destination_source_id=$3",&[&h.bucket,&target.key.as_bytes(),&h.sources[1].0]).await.unwrap().get::<_,Uuid>(0));
	}
	drop(db);
	tcp("edge-B", true).await;
	for index in 0..count {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	let frozen: i64 =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM repair_job WHERE id=ANY($1) AND state='ready' AND next_attempt_at>clock_timestamp() AND lease_owner IS NULL",
				&[&ids],
			)
			.await
			.unwrap()
			.get(0);
	assert_eq!(
		frozen, 2,
		"expired leased jobs are eligible regardless of next_attempt_at; both must be genuinely parked before installing the hold"
	);
	// Every process is ready before eligibility. Hold the exact native HEAD;
	// the worker's unchanged live token and absence of backend completion are
	// checked before release, rather than assuming a timeout remains pending.
	let barrier = Uuid::new_v4().to_string();
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"buffered-late","barrier":barrier,"method":"HEAD","path":format!("/local-b/{}",targets[0].key)}})
		)
		.await,
		200
	);
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE repair_job SET state='ready',next_attempt_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL WHERE id=$1",
			&[&ids[0]],
		)
		.await
		.unwrap();
	assert_eq!(control("barrier/wait", json!({"route":"B","barrier":barrier})).await, 200);
	let first: Uuid =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT lease_owner FROM repair_job WHERE id=$1 AND state='leased'", &[&ids[0]])
			.await
			.unwrap()
			.get(0);
	let first_token: i64 =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT lease_token FROM repair_job WHERE id=$1", &[&ids[0]])
			.await
			.unwrap()
			.get(0);
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE repair_job SET state='ready',next_attempt_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL WHERE id=$1",
			&[&ids[1]],
		)
		.await
		.unwrap();
	h.wait_copies(&targets[1].key, 2).await;
	tokio::time::timeout(Duration::from_secs(10), async {
		loop {
			let done: bool =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one("SELECT state='complete' FROM repair_job WHERE id=$1", &[&ids[1]])
					.await
					.unwrap()
					.get(0);
			if done {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	let rows =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query("SELECT id,state,lease_owner,lease_token FROM repair_job WHERE id=ANY($1)", &[&ids])
			.await
			.unwrap();
	let first_row = rows.iter().find(|r| r.get::<_, Uuid>(0) == ids[0]).unwrap();
	assert_eq!(first_row.get::<_, String>(1), "leased");
	assert_eq!(first_row.get::<_, Uuid>(2), first);
	assert_eq!(first_row.get::<_, i64>(3), first_token);
	let events = control_json("events", json!({"route":"B"})).await;
	assert!(
		!events
			.as_array()
			.unwrap()
			.iter()
			.any(|e| e["event"] == "late_backend_completed" && e["barrier"] == barrier)
	);
	let second = rows.iter().find(|r| r.get::<_, Uuid>(0) == ids[1]).unwrap();
	assert_eq!(second.get::<_, String>(1), "complete");
	// Completed jobs clear their lease owner, so the native dispatch receipt is the durable owner oracle.
	let second_owner:Uuid=h.f.state.pool.get().await.unwrap().query_one("SELECT m.worker_owner FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id JOIN object_head h ON h.head_revision_id=o.result_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND m.source_id=$3 ORDER BY m.attempt DESC LIMIT 1",&[&h.bucket,&targets[1].key.as_bytes(),&h.sources[1].0]).await.unwrap().get(0);
	assert_ne!(first, second_owner);
	assert_eq!(control("barrier/release", json!({"route":"B","barrier":barrier})).await, 200);
	h.wait_copies(&targets[0].key, 2).await;
	tokio::time::timeout(Duration::from_secs(10), async {
		loop {
			let done: bool =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one("SELECT state='complete' FROM repair_job WHERE id=$1", &[&ids[0]])
					.await
					.unwrap()
					.get(0);
			if done {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	let stats = control_json("stats", json!({"route":"B"})).await;
	assert_eq!(control("fault/clear", json!({"route":"B"})).await, 200);
	for target in &targets {
		h.cleanup_target(target).await;
	}
	for index in 0..count {
		assert_eq!(control("stop", json!({"index":index})).await, 200);
	}
	assert_eq!(
		control("configure-runtime", json!({"build":"debug","listPerSecond":1,"workerLimit":null})).await,
		200
	);
	for index in 0..count {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":format!("T10-WORK-01:n{count}"),"pass":true,"firstOwner":first,"secondOwner":second_owner,"secondFinishedBeforeRelease":true,"workerLimitPerProcess":1,"stats":stats}]})
	);
	h.f.stop().await;
}
