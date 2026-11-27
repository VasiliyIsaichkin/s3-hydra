use super::cache;
use s3_hydra::{
	objects::{
		model::{PayloadFacts, Properties, VerifiedReplica},
		state,
	},
	state::projection::Candidate,
};
use uuid::Uuid;

#[tokio::test]
async fn p13_foreground_complete_accepts_the_exact_transport_receipt_already_restored_without_replay() {
	use s3_hydra::state::native_receipts;
	let (db, service, bucket, _, sources) = cache::setup().await;
	let source = &sources[0];
	let lease = state::prepare(&service, bucket, "adopted-complete.jpg", [15; 32]).await.unwrap();
	let attempt = state::attempt(&service, &lease, source).await.unwrap();
	let c = db.pool.get().await.unwrap();
	c.execute("UPDATE mutation_attempt SET request_phase='publish_dispatched' WHERE id=$1", &[&attempt])
		.await
		.unwrap();
	drop(c);
	let receipt = serde_json::json!({"multipartTransport":{"nativeEtag":"native","nativeVersion":"owned-version"}});
	native_receipts::record(
		&db.pool,
		attempt,
		lease.operation,
		source.id,
		"multipart_transport",
		&serde_json::json!({"receipt":receipt,"nativeChecksum":null}),
	)
	.await
	.unwrap();
	assert_eq!(native_receipts::restore(&db.pool, 4).await.unwrap(), 1);
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	assert!(
		native_receipts::finalize_transport(&tx, attempt, lease.operation, lease.dispatch_token, &receipt, &None)
			.await
			.unwrap(),
		"foreground recognizes the exact restored Complete receipt"
	);
	assert!(
		!native_receipts::finalize_transport(
			&tx,
			attempt,
			lease.operation,
			lease.dispatch_token,
			&serde_json::json!({"different":true}),
			&None
		)
		.await
		.unwrap()
	);
	tx.rollback().await.unwrap();
}

#[tokio::test]
async fn p13_foreground_put_accepts_the_exact_native_receipt_already_restored_without_replay() {
	use s3_hydra::state::native_receipts;
	let (db, service, bucket, _, sources) = cache::setup().await;
	let source = &sources[0];
	let lease = state::prepare(&service, bucket, "adopted-put.jpg", [13; 32]).await.unwrap();
	let attempt = state::attempt(&service, &lease, source).await.unwrap();
	let facts = PayloadFacts {
		size: 3,
		sha256: vec![13; 32],
		etag: "\"logical\"".into(),
		properties: Properties::default(),
	};
	let c = db.pool.get().await.unwrap();
	c.execute(
		"UPDATE mutation_attempt SET request_phase='publish_dispatched',expected_native_state=$2 WHERE id=$1",
		&[&attempt, &serde_json::to_value(&facts).unwrap()],
	)
	.await
	.unwrap();
	drop(c);
	let copy = VerifiedReplica {
		verification_token: None,
		attempt,
		source: source.id,
		native_version: None,
		native_etag: "\"native\"".into(),
		config_generation: source.config,
		credential_generation: source.credential,
	};
	let value = serde_json::json!({"facts":facts,"nativeEtag":copy.native_etag,"nativeVersion":copy.native_version});
	native_receipts::record(&db.pool, attempt, lease.operation, source.id, "put", &value)
		.await
		.unwrap();
	assert_eq!(native_receipts::restore(&db.pool, 4).await.unwrap(), 1);
	state::completed(&service, &lease, &facts, &copy)
		.await
		.expect("foreground recognizes the exact restored native success");
	let revision = state::commit_verified(&service, &lease, &facts, &copy).await.unwrap().revision;
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT result_revision_id FROM operation WHERE id=$1", &[&lease.operation])
			.await
			.unwrap()
			.get::<_, Uuid>(0),
		revision
	);
	let mut changed = copy;
	changed.native_etag = "\"different\"".into();
	assert!(
		state::completed(&service, &lease, &facts, &changed).await.is_err(),
		"a different result is never an identical adoption"
	);
}

#[tokio::test]
async fn p13_foreground_delete_accepts_the_exact_native_receipt_already_restored_without_replay() {
	use s3_hydra::{objects::delete_state, state::native_receipts};
	let (db, service, bucket, _, sources) = cache::setup().await;
	let source = &sources[0];
	let lease = state::prepare_kind(&service, bucket, "adopted-delete.jpg", [14; 32], s3_hydra::state::types::OperationKind::Delete)
		.await
		.unwrap();
	let attempt = state::attempt(&service, &lease, source).await.unwrap();
	let c = db.pool.get().await.unwrap();
	c.execute("UPDATE mutation_attempt SET request_phase='publish_dispatched' WHERE id=$1", &[&attempt])
		.await
		.unwrap();
	drop(c);
	let copy = delete_state::Receipt {
		attempt,
		source: source.id,
		config: source.config,
		credential: source.credential,
		version: None,
		marker: false,
		absent: true,
	};
	let value = serde_json::json!({"kind":"delete","versionId":copy.version,"deleteMarker":copy.marker,"knownAbsent":copy.absent});
	native_receipts::record(&db.pool, attempt, lease.operation, source.id, "delete", &value)
		.await
		.unwrap();
	assert_eq!(native_receipts::restore(&db.pool, 4).await.unwrap(), 1);
	delete_state::completed(&service, &lease, &copy)
		.await
		.expect("foreground recognizes the exact restored deletion");
	delete_state::commit(&service, &lease, &copy).await.unwrap();
	let mut changed = copy;
	changed.version = Some("different".into());
	assert!(delete_state::completed(&service, &lease, &changed).await.is_err());
}

#[tokio::test]
async fn p13_unused_native_grant_does_not_cross_projection_switch() {
	let (db, service, bucket, _profile, sources) = cache::setup().await;
	let lease = state::prepare(&service, bucket, "unsent.jpg", [1; 32]).await.unwrap();
	let attempt = state::attempt(&service, &lease, &sources[0]).await.unwrap();
	let candidate = Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&db.pool).await.unwrap();
	candidate.activate(&db.pool).await.unwrap();
	assert!(
		state::phase(&service, attempt, "create_dispatched", None).await.is_err(),
		"an unused old native grant must be reauthorized in the new generation"
	);
}

#[tokio::test]
async fn p13_native_receipt_survives_cutover_and_failed_metadata_finalize() {
	let (db, service, bucket, _profile, sources) = cache::setup().await;
	let source = &sources[0];
	let lease = state::prepare(&service, bucket, "photo.jpg", [8; 32]).await.unwrap();
	let attempt = state::attempt(&service, &lease, source).await.unwrap();
	let facts = PayloadFacts {
		size: 3,
		sha256: vec![6; 32],
		etag: "\"synthetic-etag\"".into(),
		properties: Properties::default(),
	};
	let c = db.pool.get().await.unwrap();
	c.execute(
		"UPDATE mutation_attempt SET request_phase='publish_dispatched',expected_native_state=$2 WHERE id=$1",
		&[
			&attempt,
			&serde_json::json!({"size":facts.size,"sha256":facts.sha256,"etag":facts.etag,"properties":facts.properties}),
		],
	)
	.await
	.unwrap();
	drop(c);
	let candidate = Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&db.pool).await.unwrap();
	candidate.activate(&db.pool).await.unwrap();
	let owner = db.owner.get().await.unwrap();
	owner
		.batch_execute("REVOKE UPDATE ON hydra_projection_2.mutation_attempt FROM hydra_runtime")
		.await
		.unwrap();
	let copy = VerifiedReplica {
		verification_token: None,
		attempt,
		source: source.id,
		native_version: None,
		native_etag: "\"native\"".into(),
		config_generation: source.config,
		credential_generation: source.credential,
	};
	assert!(
		state::completed(&service, &lease, &facts, &copy).await.is_err(),
		"the controlled PG finalize failure must be real"
	);
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.native_response_receipt WHERE attempt_id=$1", &[&attempt])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1,
		"the independently durable receipt must survive a failed finalize"
	);
	assert_eq!(
		c.query_one("SELECT request_phase FROM hydra_projection_1.mutation_attempt WHERE id=$1", &[&attempt])
			.await
			.unwrap()
			.get::<_, String>(0),
		"publish_dispatched"
	);
	owner
		.batch_execute("GRANT UPDATE ON hydra_projection_2.mutation_attempt TO hydra_runtime")
		.await
		.unwrap();
	drop(c);
	assert_eq!(s3_hydra::state::native_receipts::restore(&db.pool, 4).await.unwrap(), 1);
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT request_phase FROM mutation_attempt WHERE id=$1", &[&attempt])
			.await
			.unwrap()
			.get::<_, String>(0),
		"native_completed"
	);
	let row = c
		.query_one(
			"SELECT config_generation,credential_generation,expected_native_state FROM mutation_attempt WHERE id=$1",
			&[&attempt],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, i64>(0), copy.config_generation);
	assert_eq!(row.get::<_, i64>(1), copy.credential_generation);
	let expected: serde_json::Value = row.get(2);
	assert_eq!(expected["size"], facts.size);
	assert_eq!(expected["sha256"], serde_json::json!(facts.sha256));
	assert_eq!(expected["etag"], facts.etag);
	assert_eq!(expected["properties"], serde_json::to_value(&facts.properties).unwrap());
	drop(c);
	let result = state::commit_verified(&service, &lease, &facts, &copy).await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT result_revision_id FROM operation WHERE id=$1", &[&lease.operation])
			.await
			.unwrap()
			.get::<_, Uuid>(0),
		result.revision
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM mutation_attempt WHERE operation_id=$1", &[&lease.operation])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1,
		"metadata restoration must never dispatch a second native attempt"
	);
}
