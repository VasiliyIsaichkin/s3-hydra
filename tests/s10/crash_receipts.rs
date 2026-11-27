use crate::{
	scenario::{Harness, Mutation},
	support::lifecycle::fixture_control::{control, control_json},
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

async fn wait_sql(h: &Harness, sql: &str, operation: Uuid) {
	tokio::time::timeout(Duration::from_secs(20), async {
		loop {
			let ready: bool = h.f.state.pool.get().await.unwrap().query_one(sql, &[&operation]).await.unwrap().get(0);
			if ready {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("causal durable state was not reached");
}

async fn fault(h: &Harness, target: &Mutation, kind: &str, barrier: &str, front: Option<usize>) {
	let path = if front.is_some() {
		format!("/{}/{}", h.bucket, target.key)
	} else {
		format!("/local-a/{}", target.key)
	};
	let mut body = json!({"fault":{"kind":kind,"barrier":barrier,"method":target.method(),"path":path}});
	if kind == "delay" {
		body["fault"]["delayMs"] = json!(0);
	}
	if target.kind == "complete" {
		body["fault"]["queryKey"] = json!("uploadId");
	}
	if let Some(owner) = front {
		body["index"] = json!(owner);
	} else {
		body["route"] = json!("A");
	}
	assert_eq!(control(if front.is_some() { "front/fault" } else { "fault" }, body).await, 200);
}

async fn exact_result(h: &Harness, target: &Mutation, owner: usize) {
	let reply = h.clients[1 - owner].get_object().bucket(h.bucket.to_string()).key(&target.key).send().await;
	if target.kind == "delete" {
		assert_eq!(reply.unwrap_err().code(), Some("NoSuchKey"));
	} else {
		assert_eq!(reply.unwrap().body.collect().await.unwrap().into_bytes().as_ref(), target.bytes);
	}
	if target.kind == "complete" {
		let before = h.count(&target.key, "object_revision").await;
		let receipt = target.send(&h.clients[1 - owner], h.bucket).await.unwrap();
		assert!(receipt["etag"].as_str().is_some());
		assert_eq!(
			h.count(&target.key, "object_revision").await,
			before,
			"Complete retry returns the saved logical receipt"
		);
	}
}

#[tokio::test]
async fn t10_crash_04_commit_without_receipt() {
	let h = Harness::new(1).await;
	for owner in 0..2 {
		for kind in ["put", "delete", "complete"] {
			let target = h.target(owner, kind).await;
			let barrier = Uuid::new_v4().to_string();
			fault(&h, &target, "response-barrier", &barrier, None).await;
			let sdk = h.clients[owner].clone();
			let request = target.clone();
			let bucket = h.bucket;
			let pending = tokio::spawn(async move { request.send(&sdk, bucket).await });
			assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
			let native = &h.sources[0].1;
			let raw = native.client.get_object().bucket("local-a").key(&target.key).send().await;
			if kind == "delete" {
				assert_eq!(raw.unwrap_err().code(), Some("NoSuchKey"));
			} else {
				assert_eq!(raw.unwrap().body.collect().await.unwrap().into_bytes().as_ref(), target.bytes);
			}
			let operation = h.operation(&target.key).await.unwrap();
			assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
			assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
			assert!(tokio::time::timeout(Duration::from_secs(5), pending).await.unwrap().unwrap().is_err());
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.execute(
					"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id=$1",
					&[&operation],
				)
				.await
				.unwrap();
			assert_eq!(control("restart", json!({"index":owner})).await, 200);
			h.independent(owner).await;
			let next = h.clients[1 - owner]
				.put_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.body(b"unsafe-replay".to_vec().into())
				.send()
				.await;
			assert_eq!(next.unwrap_err().code(), Some("OperationAborted"));
			assert_eq!(h.count(&target.key, "object_revision").await, 1);
			let evidence:Value=h.f.state.pool.get().await.unwrap().query_one("SELECT jsonb_build_object('state',o.state,'phase',m.request_phase,'verification',m.verification_state,'operationId',o.id) FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.id=$1 ORDER BY m.attempt DESC LIMIT 1",&[&operation]).await.unwrap().get(0);
			assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
			h.cleanup_target(&target).await;
			println!(
				"p10_evidence: {}",
				json!({"pass":true,"variants":[{"id":format!("T10-CRASH-04:owner{owner}-{kind}"),"pass":true,"clientAck":false,"durable":evidence,"harnessCleanup":"exact owned target only; not service resolution"}]})
			);
		}
	}
	h.f.stop().await;
}

#[tokio::test]
async fn t10_crash_05_receipt_before_publication() {
	receipt_case(false).await;
}
#[tokio::test]
async fn t10_crash_06_lost_pg_commit_reply() {
	receipt_case(true).await;
}

async fn receipt_case(commit_loss: bool) {
	let h = Harness::new(1).await;
	for owner in 0..2 {
		for kind in ["put", "delete", "complete"] {
			let target = h.target(owner, kind).await;
			let barrier = Uuid::new_v4().to_string();
			fault(&h, &target, "delay", &barrier, None).await;
			// delay0 resets exact counters without holding the native response.
			let mut lock = h.f.owner.get().await.unwrap();
			let tx = lock.transaction().await.unwrap();
			let lock_pid: i32 = tx.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
			tx.query_one(
				"SELECT head_revision_id FROM object_head WHERE bucket_id=$1 AND key_bytes=$2 FOR UPDATE",
				&[&h.bucket, &target.key.as_bytes()],
			)
			.await
			.unwrap();
			let sdk = h.clients[owner].clone();
			let request = target.clone();
			let bucket = h.bucket;
			let pending = tokio::spawn(async move { request.send(&sdk, bucket).await });
			let operation = tokio::time::timeout(Duration::from_secs(5), async {
				loop {
					if h.count(&target.key, "operation").await == 2 {
						break h.operation(&target.key).await.unwrap();
					}
					tokio::task::yield_now().await;
				}
			})
			.await
			.unwrap();
			wait_sql(
				&h,
				"SELECT EXISTS(SELECT 1 FROM mutation_attempt WHERE operation_id=$1 AND request_phase='native_completed')",
				operation,
			)
			.await;
			assert!(!pending.is_finished(), "receipt alone cannot ACK before the catalog commit");
			let mut commit_pid = None;
			if commit_loss {
				commit_pid = Some(
					tokio::time::timeout(Duration::from_secs(3), async {
						loop {
							let row =
								h.f.state
									.pool
									.get()
									.await
									.unwrap()
									.query_opt(
										"SELECT pid FROM pg_stat_activity WHERE usename=current_user AND $1=ANY(pg_blocking_pids(pid)) ORDER BY pid LIMIT 1",
										&[&lock_pid],
									)
									.await
									.unwrap();
							if let Some(row) = row {
								break row.get::<_, i32>(0);
							}
							tokio::task::yield_now().await;
						}
					})
					.await
					.unwrap(),
				);
				assert_eq!(control("pg-commit-gate", json!({"enabled":true})).await, 200);
				tx.rollback().await.unwrap();
				let waiting = tokio::time::timeout(Duration::from_secs(3), async {
					loop {
						let yes: bool =
							h.f.state
								.pool
								.get()
								.await
								.unwrap()
								.query_one(
									"SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND wait_event='SyncRep')",
									&[&commit_pid.unwrap()],
								)
								.await
								.unwrap()
								.get(0);
						if yes {
							break;
						}
						tokio::task::yield_now().await;
					}
				})
				.await;
				let stopped = control("stop", json!({"index":owner,"hard":true})).await;
				let released = control("pg-commit-gate", json!({"enabled":false})).await;
				assert_eq!(released, 200, "always restore fixture commit acknowledgements");
				assert!(waiting.is_ok());
				assert_eq!(stopped, 200);
			} else {
				assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
				tx.rollback().await.unwrap();
			}
			drop(lock);
			assert!(tokio::time::timeout(Duration::from_secs(5), pending).await.unwrap().unwrap().is_err());
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.execute(
					"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id=$1 AND phase<>'committed'",
					&[&operation],
				)
				.await
				.unwrap();
			assert_eq!(control("restart", json!({"index":owner})).await, 200);
			wait_sql(&h, "SELECT result_revision_id IS NOT NULL FROM operation WHERE id=$1", operation).await;
			if commit_loss {
				let row =
					h.f.state
						.pool
						.get()
						.await
						.unwrap()
						.query_one("SELECT request_digest::bytea,result_revision_id FROM operation WHERE id=$1", &[&operation])
						.await
						.unwrap();
				let digest: [u8; 32] = row.get::<_, Vec<u8>>(0).try_into().unwrap();
				let revision: Uuid = row.get(1);
				assert_eq!(
					s3_hydra::state::operations::lookup(&h.f.state.pool, operation, &digest).await.unwrap(),
					Some(s3_hydra::state::types::DurableOutcome::MetadataCommitted(revision))
				);
				let mut changed = digest;
				changed[0] ^= 1;
				assert!(matches!(
					s3_hydra::state::operations::lookup(&h.f.state.pool, operation, &changed).await,
					Err(s3_hydra::state::StateError::Conflict)
				));
			}
			exact_result(&h, &target, owner).await;
			h.independent(owner).await;
			let stats = control_json("stats", json!({"route":"A"})).await;
			let method = target.method();
			let path = format!("/local-a/{}", target.key);
			assert_eq!(
				stats["watchedPaths"][&path][method].as_u64(),
				Some(1),
				"publication recovery must not replay native mutation"
			);
			assert_eq!(h.count(&target.key, "object_revision").await, 2);
			assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
			h.cleanup_target(&target).await;
			println!(
				"p10_evidence: {}",
				json!({"pass":true,"variants":[{"id":format!("T10-CRASH-0{}:owner{owner}-{kind}",if commit_loss{6}else{5}),"pass":true,"operationId":operation,"clientAck":false,"nativeDispatches":1,"commitPid":commit_pid,"leaseClock":"owned fixture expiry after owner death"}]})
			);
		}
	}
	h.f.stop().await;
}

#[tokio::test]
async fn t10_crash_07_committed_without_client_ack() {
	let h = Harness::new(1).await;
	for owner in 0..2 {
		for kind in ["put", "complete"] {
			let target = h.target(owner, kind).await;
			let barrier = Uuid::new_v4().to_string();
			fault(&h, &target, "response-barrier", &barrier, Some(owner)).await;
			let sdk = h.front(owner);
			let request = target.clone();
			let bucket = h.bucket;
			let pending = tokio::spawn(async move { request.send(&sdk, bucket).await });
			assert_eq!(control("front/barrier/wait", json!({"index":owner,"barrier":barrier})).await, 200);
			assert_eq!(h.count(&target.key, "object_revision").await, 2);
			assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
			// A committed buffered reply is intentionally lost at the caller, not mistaken for an S3 backend error.
			pending.abort();
			let _ = pending.await;
			assert_eq!(control("front/barrier/release", json!({"index":owner,"barrier":barrier})).await, 200);
			assert_eq!(control("restart", json!({"index":owner})).await, 200);
			exact_result(&h, &target, owner).await;
			assert_eq!(h.count(&target.key, "object_revision").await, 2);
			assert_eq!(control("front/fault/clear", json!({"index":owner})).await, 200);
			h.cleanup_target(&target).await;
			println!(
				"p10_evidence: {}",
				json!({"pass":true,"variants":[{"id":format!("T10-CRASH-07:owner{owner}-{kind}"),"pass":true,"clientAck":false,"revisions":2}]})
			);
		}
	}
	h.f.stop().await;
}
