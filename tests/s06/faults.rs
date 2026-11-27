use super::{
	control,
	data::{lb_client, own_key, source},
	support::Fixture,
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_fault_permissions_block_repair_until_new_functional_evidence() {
	permission_recovery("HEAD", false).await;
}

#[tokio::test]
async fn t06_fault_put_permissions_block_repair_until_new_functional_evidence() {
	permission_recovery("PUT", false).await;
}

#[tokio::test]
async fn t06_fault_foreground_denial_does_not_become_a_blind_repair_retry() {
	permission_recovery("FOREGROUND", false).await;
}

#[tokio::test]
async fn t06_fault_blocked_old_job_becomes_obsolete_after_a_new_write() {
	permission_recovery("FOREGROUND", true).await;
}

async fn permission_recovery(method: &str, overwrite: bool) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (_, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-permission-{}", Uuid::new_v4());
	let foreground = method == "FOREGROUND";
	if foreground {
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"status","status":403,"method":"PUT","path":format!("/{}/{key}",a.descriptor.bucket)}})
			)
			.await,
			200
		);
	} else {
		super::tcp("edge-A", false).await;
	}
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"durable".to_vec().into())
		.send()
		.await
		.unwrap();
	let db = f.state.pool.get().await.unwrap();
	if !foreground {
		db.execute(
			"UPDATE repair_job SET state='blocked',blocked_reason='fixture_hold' WHERE destination_source_id=$1",
			&[&a_id],
		)
		.await
		.unwrap();
	}
	// Ensure the failed foreground attempt has a terminal result before recovery.
	tokio::time::timeout(Duration::from_secs(4),async {loop {
		let terminal:bool=db.query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3 AND m.request_phase='rejected')",&[&bucket,&key.as_bytes(),&a_id]).await.unwrap().get(0);
		if terminal {break;} tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	if !foreground {
		super::tcp("edge-A", true).await;
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"status","status":403,"method":method,"path":format!("/{}/{key}",a.descriptor.bucket)}})
			)
			.await,
			200
		);
		db.execute(
			"UPDATE repair_job SET state='ready',blocked_reason=NULL,next_attempt_at=clock_timestamp() WHERE destination_source_id=$1",
			&[&a_id],
		)
		.await
		.unwrap();
	}
	let blocked = tokio::time::timeout(Duration::from_secs(4), async {
		loop {
			let yes: bool = db
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM repair_job WHERE destination_source_id=$1 AND state='blocked' AND blocked_reason='permissions')",
					&[&a_id],
				)
				.await
				.unwrap()
				.get(0);
			if yes {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	if !blocked {
		let rows=db.query("SELECT m.attempt,m.request_phase,m.native_result->>'error' FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3 ORDER BY attempt",&[&bucket,&key.as_bytes(),&a_id]).await.unwrap();
		eprintln!(
			"permission_attempts:{:?}",
			rows.iter()
				.map(|r| (r.get::<_, i32>(0), r.get::<_, String>(1), r.get::<_, Option<String>>(2)))
				.collect::<Vec<_>>()
		);
	}
	if blocked {
		let before: i64 = db
			.query_one("SELECT attempt_count FROM repair_job WHERE destination_source_id=$1", &[&a_id])
			.await
			.unwrap()
			.get(0);
		// Advancing the scheduling timestamp alone is not permission recovery.
		db.execute(
			"UPDATE repair_job SET next_attempt_at=next_attempt_at-interval '1 second' WHERE destination_source_id=$1",
			&[&a_id],
		)
		.await
		.unwrap();
		tokio::time::timeout(Duration::from_millis(500), async {
			loop {
				let count: i64 = db
					.query_one("SELECT attempt_count FROM repair_job WHERE destination_source_id=$1", &[&a_id])
					.await
					.unwrap()
					.get(0);
				assert_eq!(count, before);
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.unwrap_err();
		if overwrite {
			let old_job: Uuid = db
				.query_one("SELECT id FROM repair_job WHERE destination_source_id=$1", &[&a_id])
				.await
				.unwrap()
				.get(0);
			sdk.put_object()
				.bucket(bucket.to_string())
				.key(&key)
				.body(b"replacement".to_vec().into())
				.send()
				.await
				.unwrap();
			tokio::time::timeout(Duration::from_secs(4), async {
				loop {
					let complete: bool = db
						.query_one(
							"SELECT state='complete' AND blocked_reason='superseded' FROM repair_job WHERE id=$1",
							&[&old_job],
						)
						.await
						.unwrap()
						.get(0);
					if complete {
						break;
					}
					tokio::time::sleep(Duration::from_millis(20)).await;
				}
			})
			.await
			.expect("obsolete blocked job must finish without another permission probe");
			for native in [&a, &b] {
				let got = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
				assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), b"replacement");
			}
		} else {
			let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), a_id, 0, 0).await.unwrap();
			let mut probe = s3_hydra::sources::probe::Probe {
				native: &a,
				journal: &journal,
				evidence: Vec::new(),
			};
			let checked = probe.matrix().await;
			let cleaned = probe.cleanup().await;
			checked.unwrap();
			cleaned.unwrap();
			tokio::time::timeout(Duration::from_secs(10), async {
				loop {
					let complete: bool = db
						.query_one("SELECT state='complete' FROM repair_job WHERE destination_source_id=$1", &[&a_id])
						.await
						.unwrap()
						.get(0);
					if complete {
						break;
					}
					tokio::time::sleep(Duration::from_millis(20)).await;
				}
			})
			.await
			.expect("fresh native controls must unblock repair");
			let got = a.client.get_object().bucket(&a.descriptor.bucket).key(&key).send().await.unwrap();
			assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), b"durable");
		}
	}
	for route in ["A", "B"] {
		assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
	}
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	drop(db);
	f.stop().await;
	assert!(blocked, "403 must be a visible blocked job, not an automatic retry or lost capability");
}
