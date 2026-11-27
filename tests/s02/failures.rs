use super::support::*;
use s3_hydra::{
	runtime::config::CommandKind,
	state::{
		StateError,
		capabilities::{Admission, BucketGuard, Requirement},
		operations, outbox,
		types::*,
	},
};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn admission_locks_credential_generation_even_without_requirements() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let s = source(&p.foreground).await;
	let secret = Uuid::new_v4();
	let material = Uuid::new_v4();
	let profile = Uuid::new_v4();
	let mut c = p.foreground.get().await.unwrap();
	c.execute(
		"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext) VALUES($1,'schema-fixture',$1,'not-crypto',$1,$2,$2)",
		&[&secret, &vec![0u8; 12]],
	)
	.await
	.unwrap();
	c.execute(
		"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind) VALUES($1,$2,$3,'provider')",
		&[&material, &material.to_string(), &secret],
	)
	.await
	.unwrap();
	c.execute(
		"INSERT INTO backend_credential(profile_id,key_material_id,label) VALUES($1,$2,'schema-fixture')",
		&[&profile, &material],
	)
	.await
	.unwrap();
	c.execute("UPDATE source_connection SET credential_id=$2 WHERE id=$1", &[&s, &profile])
		.await
		.unwrap();
	let guard = BucketGuard::lock(&mut c, b).await.unwrap();
	guard
		.admit(&Admission {
			binding: Uuid::new_v4(),
			source: s,
			expected_revision: 0,
			config_generation: 0,
			credential_generation: 0,
			event_id: Uuid::new_v4(),
		})
		.await
		.unwrap();
	let pool = p.foreground.clone();
	let update = tokio::spawn(async move {
		pool.get()
			.await
			.unwrap()
			.execute("UPDATE backend_credential SET generation=1 WHERE profile_id=$1", &[&profile])
			.await
			.unwrap()
	});
	let observer = p.management.get().await.unwrap();
	tokio::time::timeout(Duration::from_secs(5),async{loop {
        if observer.query_one("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE 'UPDATE backend_credential SET generation=1%')", &[]).await.unwrap().get::<_,bool>(0){break;}
        tokio::task::yield_now().await;
    }}).await.unwrap();
	guard.commit().await.unwrap();
	assert_eq!(update.await.unwrap(), 1);
	let b2 = bucket(&p.foreground).await;
	let guard = BucketGuard::lock(&mut c, b2).await.unwrap();
	assert_eq!(
		guard
			.admit(&Admission {
				binding: Uuid::new_v4(),
				source: s,
				expected_revision: 0,
				config_generation: 0,
				credential_generation: 0,
				event_id: Uuid::new_v4()
			})
			.await
			.unwrap_err(),
		StateError::Conflict
	);
}

#[tokio::test]
async fn guard_error_cannot_commit_partial_first_use_or_admission() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let s = source(&p.foreground).await;
	evidence(&p.foreground, s).await;
	let mut c = p.foreground.get().await.unwrap();
	let guard = BucketGuard::lock(&mut c, b).await.unwrap();
	let id = Uuid::new_v4();
	guard
		.admit(&Admission {
			binding: Uuid::new_v4(),
			source: s,
			expected_revision: 0,
			config_generation: 0,
			credential_generation: 0,
			event_id: id,
		})
		.await
		.unwrap();
	guard.commit().await.unwrap();
	let guard = BucketGuard::lock(&mut c, b).await.unwrap();
	// Reuse admission event ID with different payload: mutation must roll back.
	assert_eq!(
		guard
			.require(&Requirement {
				feature: "range",
				operation: "GetObject",
				evidence: &["functional".to_owned()],
				event_id: id
			})
			.await
			.unwrap_err(),
		StateError::Conflict
	);
	assert_eq!(guard.commit().await.unwrap_err(), StateError::Conflict);
	assert_eq!(
		c.query_one("SELECT count(*) FROM required_capability WHERE bucket_id=$1", &[&b])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
}

#[tokio::test]
async fn metadata_outbox_failure_rolls_back_revision_jobs_and_head() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let req = request(b, "rollback");
	let lease = operations::prepare(&p.foreground, &req, 60000).await.unwrap();
	let mut d = decision();
	d.repair_sources = vec![Uuid::new_v4()]; // FK failure after revision/outbox, before commit.
	assert!(operations::commit_metadata(&p.foreground, &lease, &d).await.is_err());
	let c = p.management.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM object_revision WHERE id=$1", &[&d.revision])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM outbox_event WHERE event_id=$1", &[&d.event_id])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
	assert_eq!(
		operations::lookup(&p.foreground, req.id, &req.request_digest).await.unwrap(),
		Some(DurableOutcome::Prepared)
	);
	d.repair_sources = vec![source(&p.foreground).await];
	operations::commit_metadata(&p.foreground, &lease, &d).await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM repair_job WHERE revision_id=$1", &[&d.revision])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	c.execute("UPDATE repair_job SET state='blocked' WHERE revision_id=$1", &[&d.revision])
		.await
		.unwrap();
}

#[tokio::test]
async fn final_lease_check_after_wait_rejects_expired_transaction() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let req = request(b, "expiry-during-commit");
	let lease = operations::prepare(&p.foreground, &req, 1000).await.unwrap();
	let d = decision();
	let mut blocker = p.management.get().await.unwrap();
	let tx = blocker.transaction().await.unwrap();
	let payload =
		serde_json::to_vec(&serde_json::json!({"schemaVersion":1,"operationId":req.id,"revisionId":d.revision,"state":"metadata_committed"})).unwrap();
	outbox::insert(
		&tx,
		&Event {
			id: d.event_id,
			producer: req.id,
			kind: "MetadataDecision",
			payload: &payload,
		},
	)
	.await
	.unwrap();
	let op = req.id;
	let revision = d.revision;
	let pool = p.foreground.clone();
	let waiter = tokio::spawn(async move { operations::commit_metadata(&pool, &lease, &d).await });
	let observer = p.management.get().await.unwrap();
	tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			if observer
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE 'INSERT INTO outbox_event%')",
					&[],
				)
				.await
				.unwrap()
				.get::<_, bool>(0)
			{
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await
	.unwrap();
	tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			if observer
				.query_one("SELECT expires_at<=clock_timestamp() FROM object_lease WHERE operation_id=$1", &[&op])
				.await
				.unwrap()
				.get::<_, bool>(0)
			{
				break;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
	})
	.await
	.unwrap();
	tx.commit().await.unwrap();
	assert_eq!(waiter.await.unwrap().unwrap_err(), StateError::StaleLease);
	assert_eq!(
		observer
			.query_one("SELECT count(*) FROM object_revision WHERE id=$1", &[&revision])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
}

#[tokio::test]
async fn serve_real_runtime_pg_management_ready_s3_bound_and_clean_shutdown() {
	use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
	let c = config(CommandKind::Serve);
	let address = c.config.listeners.operations;
	let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_s3-hydra"))
		.args(["serve", "--config", &std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap(), "--lab-stdin-shutdown"])
		.stdin(std::process::Stdio::piped())
		.stdout(std::process::Stdio::piped())
		.stderr(std::process::Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
	assert!(
		tokio::time::timeout(Duration::from_secs(5), lines.next_line())
			.await
			.unwrap()
			.unwrap()
			.is_some()
	);
	for (path, status) in [("/livez", "200"), ("/readyz", "200")] {
		let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
		stream
			.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes())
			.await
			.unwrap();
		let mut response = String::new();
		stream.read_to_string(&mut response).await.unwrap();
		assert!(response.starts_with(&format!("HTTP/1.1 {status}")));
		if path == "/readyz" {
			assert!(response.contains("\"s3Ready\":true"));
			assert!(response.contains("\"managementReady\":true"));
		}
	}
	assert!(tokio::net::TcpStream::connect(c.config.listeners.s3).await.is_ok());
	drop(child.stdin.take());
	assert!(tokio::time::timeout(Duration::from_secs(5), child.wait()).await.unwrap().unwrap().success());
}
