use super::{local::control, review::native, support::Fixture};
use s3_hydra::sources::{journal::Journal, probe::Probe, recovery};
use serde_json::{Value, json};
use uuid::Uuid;
async fn setup(f: &Fixture) -> (Uuid, super::support::Session) {
	let admin = f.login().await;
	let credential = f
		.call(
			"POST",
			"/credentials",
			json!({"name":"recovery","keyPair":{"accessKeyId":"recovery","secretAccessKey":"synthetic-recovery-secret"}}),
			&admin,
			None,
			None,
		)
		.await;
	let id = Uuid::new_v4();
	let credential = Uuid::parse_str(credential.body["id"].as_str().unwrap()).unwrap();
	f.state.pool.get().await.unwrap().execute("INSERT INTO source_connection(id,label,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id) VALUES($1,'recovery',$2,$2,'local-a','local','path',$3)",&[&id,&f.config.config.sources.tls_trust_profiles[0].endpoint_origin,&credential]).await.unwrap();
	(id, admin)
}
#[tokio::test]
async fn pending_failure_does_not_starve_another_source_or_later_batch() {
	let f = Fixture::new().await;
	let (bad, _) = setup(&f).await;
	let good = Uuid::new_v4();
	let c = f.state.pool.get().await.unwrap();
	c.execute("INSERT INTO source_connection(id,label,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id) SELECT $1,'good',endpoint,normalized_endpoint,'local-b',region,addressing_style,credential_id FROM source_connection WHERE id=$2",&[&good,&bad]).await.unwrap();
	// Same credential profile, but only the interrupted source has a pending run.
	let pending_run = Uuid::new_v4();
	c.execute("INSERT INTO probe_run(id,source_id,generation,credential_generation,state,temporary_keys,upload_ids,version_ids,cleanup_status) VALUES($1,$2,0,0,'running','{}','{}','{}','pending')",&[&pending_run,&bad]).await.unwrap();
	// Corrupt synthetic fixture ciphertext so recovery consistently fails before S3.
	c.execute("UPDATE encrypted_secret SET ciphertext=decode('00','hex') WHERE id=(SELECT k.encrypted_secret_id FROM source_connection s JOIN backend_credential b ON b.profile_id=s.credential_id JOIN key_material k ON k.id=b.key_material_id WHERE s.id=$1)",&[&bad]).await.unwrap();
	let first = Uuid::new_v4();
	let second = Uuid::new_v4();
	c.execute("INSERT INTO source_operation(id,source_id,kind,state,started,created_at) VALUES($1,$2,'source_diagnostics','running',true,now()-interval '2 hours'),($3,$4,'source_diagnostics','running',true,now()-interval '1 hour')",&[&first,&bad,&second,&good]).await.unwrap();
	drop(c);
	assert!(recovery::pending(&f.state).await.is_err());
	let c = f.state.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT state FROM source_operation WHERE id=$1", &[&second])
			.await
			.unwrap()
			.get::<_, String>(0),
		"blocked",
		"head failure must not block a different source"
	);
	// More broken rows than LIMIT 16 must leave the oldest eligible batch.
	for _ in 0..17 {
		c.execute(
			"INSERT INTO source_operation(id,source_id,kind,state,started,created_at) VALUES($1,$2,'source_diagnostics','running',true,now()-interval '2 hours')",
			&[&Uuid::new_v4(), &bad],
		)
		.await
		.unwrap();
	}
	let last = Uuid::new_v4();
	c.execute(
		"INSERT INTO source_operation(id,source_id,kind,state,started) VALUES($1,$2,'source_diagnostics','running',true)",
		&[&last, &good],
	)
	.await
	.unwrap();
	drop(c);
	let _ = recovery::pending(&f.state).await;
	let _ = recovery::pending(&f.state).await;
	let c = f.state.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT state FROM source_operation WHERE id=$1", &[&last])
			.await
			.unwrap()
			.get::<_, String>(0),
		"blocked",
		"retry scheduling must let the next batch progress"
	);
	// This intentionally failed recovery fixture has no native keys or intents.
	let retry = c
		.query_one(
			"SELECT last_error_code,retry_count,next_attempt_at>clock_timestamp() FROM source_operation WHERE id=$1",
			&[&first],
		)
		.await
		.unwrap();
	assert_eq!(retry.get::<_, String>(0), "CredentialUnavailable");
	assert_eq!(retry.get::<_, i32>(1), 1);
	assert!(retry.get::<_, bool>(2), "no busy-loop before persisted retry time");
	let attempts = c
		.query_one("SELECT sum(retry_count)::bigint FROM source_operation", &[])
		.await
		.unwrap()
		.get::<_, i64>(0);
	drop(c);
	recovery::pending(&f.state).await.unwrap();
	let c = f.state.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT sum(retry_count)::bigint FROM source_operation", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		attempts,
		"a poll without due rows must do no work"
	);
	assert_eq!(c.query_one("SELECT count(*) FROM probe_intent", &[]).await.unwrap().get::<_, i64>(0), 0);
	drop(c);
	f.stop().await;
}
#[tokio::test]
async fn native_copy_negative_403_reset_503_and_no_such_key_keep_four_states() {
	let f = Fixture::new().await;
	let (source, _) = setup(&f).await;
	let native = native(&f, "local-a");
	let journal = Journal::start(f.state.pool.clone(), source, 0, 0).await.unwrap();
	let mut probe = Probe {
		native: &native,
		journal: &journal,
		evidence: vec![],
	};
	let key = probe.key().await.unwrap();
	probe.put(&key, b"copy source".to_vec(), None, false).await.unwrap();
	for (fault, expected) in [
		(json!({"kind":"status","status":403}), "forbidden"),
		(json!({"kind":"reset"}), "unknown"),
		(json!({"kind":"status","status":503}), "unknown"),
		(json!({"kind":"status","status":404}), "unknown"),
	] {
		let mut fault = fault;
		fault["method"] = json!("PUT");
		fault["copyCondition"] = json!("\"never-matches\"");
		control("fault", json!({"route":"A","fault":fault})).await;
		probe.copy(&key).await.unwrap();
		assert_eq!(
			probe.evidence.iter().rev().find(|e| e["feature"] == "source_if_match").unwrap()["state"],
			expected
		);
	}
	probe.cleanup().await.unwrap();
	f.stop().await;
}
async fn terminal(f: &Fixture, id: Uuid) -> Value {
	for _ in 0..200 {
		let c = f.state.pool.get().await.unwrap();
		let row = c.query_one("SELECT state,report FROM source_operation WHERE id=$1", &[&id]).await.unwrap();
		if row.get::<_, String>(0) != "running" {
			return row.get(1);
		}
		drop(c);
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	}
	panic!("operation remained running");
}
#[tokio::test]
async fn accepted_operations_recover_commit_crash_and_failed_finalize() {
	let f = Fixture::new().await;
	let (source, admin) = setup(&f).await;
	let dto = f.call("GET", &format!("/sources/{source}"), json!(null), &admin, None, None).await;
	// Accepted commit, but the wakeup cannot acquire ownership: the durable poller must recover it.
	let lock = recovery::SourceLock::acquire(&f.state, source).await.unwrap();
	let accepted = f
		.call(
			"POST",
			&format!("/sources/{source}/diagnostics"),
			json!({}),
			&admin,
			dto.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(accepted.status, 202);
	let op = Uuid::parse_str(accepted.body["id"].as_str().unwrap()).unwrap();
	tokio::time::sleep(std::time::Duration::from_millis(50)).await;
	assert!(
		!f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT started FROM source_operation WHERE id=$1", &[&op])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	drop(lock);
	let restarted = s3_hydra::management::Management::new(&f.config, f.state.pool.clone()).await.unwrap();
	recovery::pending(&restarted).await.unwrap();
	assert_eq!(terminal(&f, op).await["cleanup"], "clean");
	// The next accepted worker loses its response at a read barrier; cancellation releases ownership.
	let op2 = Uuid::new_v4();
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"INSERT INTO source_operation(id,source_id,kind,state) VALUES($1,$2,'source_diagnostics','running')",
			&[&op2, &source],
		)
		.await
		.unwrap();
	let barrier = Uuid::new_v4().to_string();
	control("fault", json!({"route":"A","fault":{"kind":"barrier","method":"GET","barrier":barrier}})).await;
	let state = f.state.clone();
	let worker = tokio::spawn(async move { recovery::operation(&state, source, op2).await });
	control("barrier/wait", json!({"route":"A","barrier":barrier})).await;
	worker.abort();
	assert!(worker.await.unwrap_err().is_cancelled());
	control("barrier/release", json!({"route":"A","barrier":barrier})).await;
	recovery::pending(&restarted).await.unwrap();
	assert_eq!(terminal(&f, op2).await["code"], "DiagnosticInterrupted");
	// A durable mutation at the crash boundary is cleaned, never replayed as a new matrix.
	let op3 = Uuid::new_v4();
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"INSERT INTO source_operation(id,source_id,kind,state,started) VALUES($1,$2,'source_diagnostics','running',true)",
			&[&op3, &source],
		)
		.await
		.unwrap();
	let journal = Journal::start_for_operation(f.state.pool.clone(), source, 0, 0, Some(op3)).await.unwrap();
	let native = native(&f, "local-a");
	let probe = Probe {
		native: &native,
		journal: &journal,
		evidence: vec![],
	};
	let key = probe.key().await.unwrap();
	probe.put(&key, b"committed before crash".to_vec(), None, false).await.unwrap();
	recovery::pending(&restarted).await.unwrap();
	assert_eq!(terminal(&f, op3).await["cleanup"], "clean");
	assert!(probe.get(&key, None).await.is_err());
	// A failed final UPDATE must remain retryable after the mutation result was already resolved.
	let owner = f.owner.get().await.unwrap();
	owner.batch_execute("CREATE FUNCTION fail_source_finalize() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.state<>'running' THEN RAISE EXCEPTION 'test finalize unavailable'; END IF; RETURN NEW; END $$; CREATE TRIGGER fail_source_finalize BEFORE UPDATE ON source_operation FOR EACH ROW EXECUTE FUNCTION fail_source_finalize();").await.unwrap();
	let op4 = Uuid::new_v4();
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"INSERT INTO source_operation(id,source_id,kind,state) VALUES($1,$2,'source_diagnostics','running')",
			&[&op4, &source],
		)
		.await
		.unwrap();
	assert!(recovery::pending(&restarted).await.is_err());
	let count = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT count(*) FROM probe_run WHERE operation_id=$1", &[&op4])
		.await
		.unwrap()
		.get::<_, i64>(0);
	owner
		.batch_execute("DROP TRIGGER fail_source_finalize ON source_operation; DROP FUNCTION fail_source_finalize();")
		.await
		.unwrap();
	owner
		.execute("UPDATE source_operation SET next_attempt_at=clock_timestamp() WHERE id=$1", &[&op4])
		.await
		.unwrap();
	drop(owner);
	recovery::pending(&restarted).await.unwrap();
	assert_eq!(terminal(&f, op4).await["code"], "DiagnosticInterrupted");
	assert_eq!(
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM probe_run WHERE operation_id=$1", &[&op4])
			.await
			.unwrap()
			.get::<_, i64>(0),
		count,
		"no blind matrix replay"
	);
	let next = f
		.call(
			"POST",
			&format!("/sources/{source}/diagnostics"),
			json!({}),
			&admin,
			dto.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(next.status, 202);
	assert_eq!(
		terminal(&f, Uuid::parse_str(next.body["id"].as_str().unwrap()).unwrap()).await["cleanup"],
		"clean"
	);
	f.stop().await;
}

#[tokio::test]
async fn versioning_change_invalidates_mode_and_returns_typed_conflicts() {
	let f = Fixture::new().await;
	let (source, admin) = setup(&f).await;
	let bucket = format!("review-{}", Uuid::new_v4());
	let native = native(&f, &bucket);
	native.client.create_bucket().bucket(&bucket).send().await.unwrap();
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE source_connection SET bucket_name=$2 WHERE id=$1", &[&source, &bucket])
		.await
		.unwrap();
	let journal = Journal::start(f.state.pool.clone(), source, 0, 0).await.unwrap();
	let mut probe = Probe {
		native: &native,
		journal: &journal,
		evidence: vec![],
	};
	assert!(probe.safety().await.is_err()); // fixture's no-lock response is intentionally fail-closed, after mode read
	native
		.client
		.put_bucket_versioning()
		.bucket(&bucket)
		.versioning_configuration(
			aws_sdk_s3::types::VersioningConfiguration::builder()
				.status(aws_sdk_s3::types::BucketVersioningStatus::Enabled)
				.build(),
		)
		.send()
		.await
		.unwrap();
	assert!(probe.safety().await.is_err());
	let c = f.state.pool.get().await.unwrap();
	let modes = c
		.query(
			"SELECT feature FROM capability_evidence WHERE source_id=$1 AND operation='GetBucketVersioning' AND state='supported' AND feature IN ('versioning_enabled','versioning_disabled')",
			&[&source],
		)
		.await
		.unwrap();
	assert_eq!(modes.len(), 1);
	assert_eq!(modes[0].get::<_, String>(0), "versioning_enabled");
	let native_modes = c.query(
		"SELECT feature FROM capability_evidence WHERE source_id=$1 AND operation='GetBucketVersioning' AND state='supported' AND feature IN ('native_never_enabled','native_enabled','native_suspended')",
		&[&source],
	).await.unwrap();
	assert_eq!(
		native_modes.len(),
		1,
		"native modes replace each other independently of the policy compatibility fact"
	);
	assert_eq!(native_modes[0].get::<_, String>(0), "native_enabled");
	drop(c);
	probe.cleanup().await.unwrap();
	let logical = f
		.call(
			"POST",
			"/buckets",
			json!({"name":"review-disabled","displayName":"review","policy":{"conflictMode":"primary_site","versioningMode":"disabled"}}),
			&admin,
			None,
			None,
		)
		.await;
	for evidence in ["unknown", "forbidden"] {
		journal
			.evidence(
				"GetBucketVersioning",
				"versioning_disabled",
				evidence,
				"configuration_read",
				"negative fixture control",
			)
			.await
			.unwrap();
		let response = f
			.call(
				"POST",
				&format!("/buckets/{}/sources", logical.body["id"].as_str().unwrap()),
				json!({"sourceId":source}),
				&admin,
				logical.body["revision"].as_str(),
				None,
			)
			.await;
		assert_eq!(response.status, 409);
		assert_eq!(response.body["code"], "SourceCapabilityConflict");
		let details = response.body["details"].as_array().unwrap();
		assert!(!details.is_empty() && details.len() <= 256);
		assert!(Uuid::parse_str(response.body["requestId"].as_str().unwrap()).is_ok());
		for detail in details {
			assert_eq!(detail["capability"], "versioning");
			assert_eq!(detail["sourceId"], source.to_string());
			assert_eq!(detail["action"], "GetBucketVersioning");
			assert!(detail["reason"].as_str().unwrap().contains(evidence));
			assert!(
				detail
					.as_object()
					.unwrap()
					.keys()
					.all(|key| ["capability", "reason", "sourceId", "action"].contains(&key.as_str()))
			);
		}
	}
	native.client.delete_bucket().bucket(&bucket).send().await.unwrap();
	f.stop().await;
}
