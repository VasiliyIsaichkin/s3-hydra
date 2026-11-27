use super::{
	local::control,
	review::native,
	support::{Fixture, Session},
};
use s3_hydra::{
	management::keys,
	sources::{apply, journal::Journal, probe::Probe, recovery},
};
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
async fn levels_survive_pg_api_and_versioning_policy_requires_configuration_read() {
	let f = Fixture::new().await;
	let (_, source, admin) = setup(&f).await;
	let journal = Journal::start(f.state.pool.clone(), source, 0, 0).await.unwrap();
	let native = native(&f, "local-a");
	let mut probe = Probe {
		native: &native,
		journal: &journal,
		evidence: vec![],
	};
	assert!(probe.safety().await.is_err()); // Actual configuration read before fail-closed lock check.
	probe.io_matrix().await.unwrap();
	probe.cleanup().await.unwrap();
	let response = f.call("GET", &format!("/sources/{source}/capabilities"), Value::Null, &admin, None, None).await;
	assert_eq!(response.status, 200);
	let evidence = response.body["evidence"].as_array().unwrap();
	for (operation, feature, level) in [
		("PutGetHead", "basic", "functional_positive"),
		("GetObject", "range_closed_open_suffix_416", "functional_positive_negative"),
		("CopyObject", "destination_fencing", "untested"),
		("GetBucketVersioning", "versioning_disabled", "configuration_read"),
	] {
		let c = f.state.pool.get().await.unwrap();
		assert_eq!(
			c.query_one(
				"SELECT evidence_level FROM capability_evidence WHERE source_id=$1 AND operation=$2 AND feature=$3",
				&[&source, &operation, &feature]
			)
			.await
			.unwrap()
			.get::<_, String>(0),
			level
		);
		assert!(
			evidence
				.iter()
				.any(|e| e["evidenceLevel"] == level && e["reason"].as_str().unwrap().contains(feature))
		);
	}
	let bucket = f
		.call(
			"POST",
			"/buckets",
			json!({"name":"final-levels","displayName":"levels","policy":{"conflictMode":"primary_site"}}),
			&admin,
			None,
			None,
		)
		.await;
	let id = Uuid::parse_str(bucket.body["id"].as_str().unwrap()).unwrap();
	let c = f.state.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT required_evidence FROM required_capability WHERE bucket_id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, Vec<String>>(0),
		vec!["configuration_read"]
	);
	drop(c);
	f.stop().await;
}

async fn setup(f: &Fixture) -> (Uuid, Uuid, Session) {
	let admin = f.login().await;
	let c = f
		.call(
			"POST",
			"/credentials",
			json!({"name":"final","keyPair":{"accessKeyId":"final-old","secretAccessKey":"synthetic-final-old"}}),
			&admin,
			None,
			None,
		)
		.await;
	let credential = Uuid::parse_str(c.body["id"].as_str().unwrap()).unwrap();
	let source = Uuid::new_v4();
	f.state.pool.get().await.unwrap().execute("INSERT INTO source_connection(id,label,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id) VALUES($1,'final',$2,$2,'local-a','local','path',$3)",&[&source,&f.config.config.sources.tls_trust_profiles[0].endpoint_origin,&credential]).await.unwrap();
	(credential, source, admin)
}
async fn patch(f: &Fixture, credential: Uuid, admin: &Session) -> Value {
	let path = format!("/credentials/{credential}");
	let old = f.call("GET", &path, Value::Null, admin, None, None).await;
	let result = f
		.call(
			"PATCH",
			&path,
			json!({"keyPair":{"accessKeyId":"final-new","secretAccessKey":"synthetic-final-new"}}),
			admin,
			old.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(result.status, 202, "{:?}", result.body);
	result.body
}
#[tokio::test]
async fn credential_apply_multi_source_success_blocked_and_stale_cas() {
	let f = Fixture::new().await;
	let (credential, source, admin) = setup(&f).await;
	let other = Uuid::new_v4();
	f.state.pool.get().await.unwrap().execute("INSERT INTO source_connection(id,label,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id) SELECT $1,'other',endpoint,normalized_endpoint,'local-b',region,addressing_style,credential_id FROM source_connection WHERE id=$2",&[&other,&source]).await.unwrap();
	let first = patch(&f, credential, &admin).await;
	assert_eq!(first["targets"].as_array().unwrap().len(), 2);
	let id = Uuid::parse_str(first["id"].as_str().unwrap()).unwrap();
	apply::pending(&f.state).await.unwrap();
	let c = f.state.pool.get().await.unwrap();
	let ops = c
		.query("SELECT operation_id FROM credential_apply_target WHERE apply_id=$1 ORDER BY source_id", &[&id])
		.await
		.unwrap();
	assert_eq!(ops.len(), 2);
	// Synthetic native completion seam: no claim that the fixture supports production safety.
	c.execute(
		"UPDATE source_connection SET applied_config_generation=config_generation,applied_credential_generation=1 WHERE credential_id=$1",
		&[&credential],
	)
	.await
	.unwrap();
	let op: Uuid = ops[0].get(0);
	drop(c);
	recovery::finalize(&f.state, op, &json!({"status":"PASS","cleanup":"clean"})).await.unwrap();
	apply::pending(&f.state).await.unwrap();
	let c = f.state.pool.get().await.unwrap();
	assert_eq!(keys::operation_dto(&**c, id).await.unwrap()["state"], "pending");
	drop(c);
	recovery::finalize(&f.state, ops[1].get(0), &json!({"status":"PASS","cleanup":"clean"}))
		.await
		.unwrap();
	apply::pending(&f.state).await.unwrap();
	let c = f.state.pool.get().await.unwrap();
	let done = keys::operation_dto(&**c, id).await.unwrap();
	assert_eq!(done["state"], "succeeded");
	assert_ne!(done["revision"], first["revision"]);
	assert_ne!(done["updatedAt"], first["updatedAt"]);
	let profile = c
		.query_one(
			"SELECT apply_state,applied_generation FROM backend_credential WHERE profile_id=$1",
			&[&credential],
		)
		.await
		.unwrap();
	assert_eq!(profile.get::<_, String>(0), "applied");
	assert_eq!(profile.get::<_, i64>(1), 1);
	drop(c);
	let stale = patch(&f, credential, &admin).await;
	let latest = patch(&f, credential, &admin).await;
	apply::pending(&f.state).await.unwrap();
	let c = f.state.pool.get().await.unwrap();
	let stale_id = Uuid::parse_str(stale["id"].as_str().unwrap()).unwrap();
	assert_eq!(keys::operation_dto(&**c, stale_id).await.unwrap()["state"], "failed");
	assert_eq!(
		c.query_one("SELECT apply_state FROM backend_credential WHERE profile_id=$1", &[&credential])
			.await
			.unwrap()
			.get::<_, String>(0),
		"pending"
	);
	drop(c);
	// Real poller executes both native safety failures; all targets become terminal.
	recovery::pending(&f.state).await.unwrap();
	let c = f.state.pool.get().await.unwrap();
	let latest_id = Uuid::parse_str(latest["id"].as_str().unwrap()).unwrap();
	assert_eq!(keys::operation_dto(&**c, latest_id).await.unwrap()["state"], "blocked");
	drop(c);
	f.stop().await;
}

#[tokio::test]
async fn cleanup_pending_poll_retries_503_and_403_after_credential_repair() {
	let f = Fixture::new().await;
	let (credential, source, admin) = setup(&f).await;
	for status in [503, 403] {
		let generation = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT generation FROM backend_credential WHERE profile_id=$1", &[&credential])
			.await
			.unwrap()
			.get::<_, i64>(0);
		let op = Uuid::new_v4();
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.execute(
				"INSERT INTO source_operation(id,source_id,kind,state,started) VALUES($1,$2,'source_diagnostics','running',true)",
				&[&op, &source],
			)
			.await
			.unwrap();
		let journal = Journal::start_for_operation(f.state.pool.clone(), source, 0, generation, Some(op))
			.await
			.unwrap();
		let native = native(&f, "local-a");
		let probe = Probe {
			native: &native,
			journal: &journal,
			evidence: vec![],
		};
		let key = probe.key().await.unwrap();
		probe.put(&key, b"cleanup-owned".to_vec(), None, false).await.unwrap();
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":status,"method":"DELETE","path":format!("/local-a/{key}")}}),
		)
		.await;
		recovery::pending(&f.state).await.unwrap();
		let c = f.state.pool.get().await.unwrap();
		let pending = f.call("GET", &format!("/operations/{op}"), Value::Null, &admin, None, None).await.body;
		assert_eq!(pending["state"], "running");
		assert_eq!(pending["progress"]["cleanupState"], "pending");
		assert!(
			c.query_one("SELECT next_attempt_at>clock_timestamp() FROM source_operation WHERE id=$1", &[&op])
				.await
				.unwrap()
				.get::<_, bool>(0)
		);
		drop(c);
		if status == 403 {
			patch(&f, credential, &admin).await;
		}
		// Advance the owned fixture's source clock too. Forcing only the job
		// deadline must not bypass the controller's independent Retry-After.
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.execute(
				"UPDATE source_backpressure SET epoch=epoch+1,retry_at=clock_timestamp(),next_dispatch_at=clock_timestamp() WHERE source_id=$1",
				&[&source],
			)
			.await
			.unwrap();
		f.state.backpressure.refresh().await.unwrap();
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.execute("UPDATE source_operation SET next_attempt_at=clock_timestamp() WHERE id=$1", &[&op])
			.await
			.unwrap();
		recovery::pending(&f.state).await.unwrap();
		let c = f.state.pool.get().await.unwrap();
		let done = f.call("GET", &format!("/operations/{op}"), Value::Null, &admin, None, None).await.body;
		assert_eq!(done["state"], "blocked");
		assert_eq!(done["progress"]["cleanupState"], "complete");
		assert_ne!(done["revision"], pending["revision"]);
		assert_ne!(done["updatedAt"], pending["updatedAt"]);
		assert_eq!(
			c.query_one("SELECT count(*) FROM probe_intent WHERE run_id=$1 AND state<>'resolved'", &[&journal.run])
				.await
				.unwrap()
				.get::<_, i64>(0),
			0
		);
		drop(c);
		assert!(probe.get(&key, None).await.is_err());
	}
	recovery::pending(&f.state).await.unwrap();
	f.stop().await;
}

#[tokio::test]
async fn reveal_generation_is_coherent_at_material_read_barrier() {
	let f = Fixture::new().await;
	let (credential, _, _) = setup(&f).await;
	let owner = f.owner.get().await.unwrap();
	owner.batch_execute("CREATE FUNCTION material_barrier() RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(924071); RETURN true; END $$; GRANT EXECUTE ON FUNCTION material_barrier() TO hydra_runtime; ALTER TABLE encrypted_secret ENABLE ROW LEVEL SECURITY; CREATE POLICY material_barrier ON encrypted_secret FOR SELECT TO hydra_runtime USING(material_barrier()); SELECT pg_advisory_lock(924071);").await.unwrap();
	let state = f.state.clone();
	let reader = tokio::spawn(async move {
		let mut c = state.pool.get().await.unwrap();
		let tx = c.transaction().await.unwrap();
		let result = keys::reveal(&state, &tx, "credentials", credential).await.unwrap();
		tx.commit().await.unwrap();
		result
	});
	wait_lock(&owner, "advisory").await;
	// Writer acquires the same backend lock as PATCH before changing material.
	let pool = f.owner.clone();
	let writer = tokio::spawn(async move {
		let mut c = pool.get().await.unwrap();
		let tx = c.transaction().await.unwrap();
		tx.query_one("SELECT profile_id FROM backend_credential WHERE profile_id=$1 FOR UPDATE", &[&credential])
			.await
			.unwrap();
		tx.execute(
			"UPDATE key_material SET access_key_id='final-new' WHERE id=(SELECT key_material_id FROM backend_credential WHERE profile_id=$1)",
			&[&credential],
		)
		.await
		.unwrap();
		tx.execute("UPDATE backend_credential SET generation=generation+1 WHERE profile_id=$1", &[&credential])
			.await
			.unwrap();
		tx.commit().await.unwrap();
	});
	wait_lock(&owner, "transactionid").await;
	assert!(!writer.is_finished());
	owner.batch_execute("SELECT pg_advisory_unlock(924071)").await.unwrap();
	let pair = reader.await.unwrap();
	writer.await.unwrap();
	assert_eq!(pair["accessKeyId"], "final-old");
	assert_eq!(pair["generation"], "0");
	owner
		.batch_execute(
			"DROP POLICY material_barrier ON encrypted_secret; ALTER TABLE encrypted_secret DISABLE ROW LEVEL SECURITY; DROP FUNCTION material_barrier();",
		)
		.await
		.unwrap();
	drop(owner);
	let mut c = f.state.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let pair = keys::reveal(&f.state, &tx, "credentials", credential).await.unwrap();
	assert_eq!(pair["accessKeyId"], "final-new");
	assert_eq!(pair["generation"], "1");
	tx.commit().await.unwrap();
	drop(c);
	f.stop().await;
}
async fn wait_lock(c: &tokio_postgres::Client, kind: &str) {
	tokio::time::timeout(std::time::Duration::from_secs(5), async {
		loop {
			if c.query_one("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype=$1 AND NOT granted)", &[&kind])
				.await
				.unwrap()
				.get::<_, bool>(0)
			{
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(5)).await;
		}
	})
	.await
	.expect("deterministic PG barrier reached");
}
