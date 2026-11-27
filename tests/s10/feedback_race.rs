use crate::{scenario::Harness, support::lifecycle::fixture_control::control};
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn t10_sched_04_old_snapshot_cannot_replace_new_feedback_generation() {
	let h = Harness::new(1).await;
	let target = h.target(0, "put").await;
	let source = h.sources[0].0;
	let owner = h.f.owner.get().await.unwrap();
	owner.batch_execute("SELECT pg_advisory_lock(91009,1)").await.unwrap();
	// Freeze an actual connector feedback INSERT after its generation SELECT,
	// before ON CONFLICT. A separate committed row models the newer feedback.
	owner
		.batch_execute(&format!(
			r#"
		CREATE FUNCTION p10_feedback_insert_barrier() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
		 IF NEW.source_id='{source}'::uuid AND NEW.config_generation=0 THEN
		  PERFORM pg_advisory_xact_lock(91009,2);
		  WHILE NOT pg_try_advisory_xact_lock(91009,1) LOOP PERFORM pg_sleep(0.01); END LOOP;
		 END IF;
		 RETURN NEW;
		END $$;
		CREATE TRIGGER p10_feedback_insert_barrier BEFORE INSERT ON source_backpressure FOR EACH ROW EXECUTE FUNCTION p10_feedback_insert_barrier();
	"#
		))
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":503,"errorCode":"SlowDown","method":"GET","path":format!("/local-a/{}",target.key)}})
		)
		.await,
		200
	);
	let (sdk, bucket, key) = (h.clients[0].clone(), h.bucket.to_string(), target.key.clone());
	let request = tokio::spawn(async move { sdk.get_object().bucket(bucket).key(key).send().await });
	tokio::time::timeout(Duration::from_secs(2), async {
		loop {
			let entered: bool = owner
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND classid=91009 AND objid=2 AND granted)",
					&[],
				)
				.await
				.unwrap()
				.get(0);
			if entered {
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await
	.expect("actual old-generation feedback must reach the BEFORE INSERT barrier");
	let started = std::time::Instant::now();
	owner
		.execute("UPDATE source_connection SET config_generation=1 WHERE id=$1", &[&source])
		.await
		.unwrap();
	owner.execute("INSERT INTO source_backpressure(source_id,config_generation,credential_generation,epoch,strikes,max_parallel,spacing_ms,retry_at,next_dispatch_at,last_status) VALUES($1,1,0,7,2,1,4000,clock_timestamp()+interval '30 seconds',clock_timestamp()+interval '30 seconds',429)",&[&source]).await.unwrap();
	let old_waiting: bool = owner
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND classid=91009 AND objid=2 AND granted)",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	owner.batch_execute("SELECT pg_advisory_unlock(91009,1)").await.unwrap();
	assert!(
		old_waiting && started.elapsed() < Duration::from_secs(1),
		"the new feedback must commit while the old SQL statement is still held"
	);
	assert!(request.await.unwrap().is_err());
	// The lock is released only when the actual old feedback transaction ends.
	tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			let waiting: bool = owner
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND classid=91009 AND objid=2 AND granted)",
					&[],
				)
				.await
				.unwrap()
				.get(0);
			if !waiting {
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await
	.unwrap();
	let actual = owner
		.query_one(
			"SELECT config_generation,epoch,strikes,last_status,spacing_ms FROM source_backpressure WHERE source_id=$1",
			&[&source],
		)
		.await
		.unwrap();
	owner
		.batch_execute("DROP TRIGGER p10_feedback_insert_barrier ON source_backpressure; DROP FUNCTION p10_feedback_insert_barrier()")
		.await
		.unwrap();
	assert_eq!(
		actual.get::<_, i64>(0),
		1,
		"stale INSERT SELECT snapshot must not replace newer committed feedback"
	);
	assert_eq!(
		(
			actual.get::<_, i64>(1),
			actual.get::<_, i32>(2),
			actual.get::<_, i32>(3),
			actual.get::<_, i32>(4)
		),
		(7, 2, 429, 4000)
	);
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-SCHED-04:new-generation-race","pass":true,"control":"old actual HTTP503 feedback vs committed newer PG generation","newStatePreserved":true}]})
	);
	drop(owner);
	h.cleanup_target(&target).await;
	h.f.stop().await;
}
