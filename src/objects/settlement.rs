use super::{ObjectService, model::unavailable};
use uuid::Uuid;

/// Only an already-authorized dispatch may proceed after first-copy ACK. The
/// pending phase prevents a new destructive mutation of the same object.
pub async fn dispatch(service: &ObjectService, attempt: Uuid, token: i64) -> s3s::S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let context = tx
		.query_one("SELECT operation_id,observation_binding,EXISTS(SELECT 1 FROM runtime_state WHERE installation_id=$2 AND site_id=$3 AND epoch=$4 AND NOT recovery_required AND writer_ready) FROM mutation_attempt WHERE id=$1", &[&attempt, &service.management.recovery.installation, &service.management.recovery.site, &service.management.recovery.epoch])
		.await
		.map_err(unavailable)?;
	service.management.recovery.observe(context.get(2)).map_err(unavailable)?;
	let operation: Uuid = context.get(0);
	crate::replication::materialize::guard(&tx, attempt)
		.await
		.map_err(|_| s3s::s3_error!(OperationAborted))?;
	if context.get::<_, Option<Uuid>>(1).is_some() && !super::observation::authority::attempt_guard(&tx, attempt).await? {
		super::multipart::state::commit_operation(service, tx, operation).await?;
		return Err(s3s::s3_error!(OperationAborted));
	}
	// Serialize unused publication permission with reuse of the per-Key row.
	// A PG lease is not physical S3 fencing: this check applies only before
	// dispatch and must never be used to replay an already dispatched request.
	let current = tx
		.query_opt(
			"SELECT l.operation_id FROM object_lease l JOIN operation o ON o.bucket_id=l.bucket_id AND o.key_bytes=l.key_bytes WHERE o.id=$1 FOR UPDATE OF l",
			&[&operation],
		)
		.await
		.map_err(unavailable)?
		.is_some_and(|r| r.get::<_, Uuid>(0) == operation);
	if !current {
		tx.execute("UPDATE mutation_attempt SET request_phase='rejected',completion_authorized=false,verification_state='terminal_error',native_result=COALESCE(native_result,'{}')||'{\"error\":\"KeyOwnerChanged\"}'::jsonb,updated_at=clock_timestamp() WHERE id=$1 AND dispatch_token=$2 AND worker_owner=$3 AND request_phase IN ('publish_armed','staging')",&[&attempt,&token,&service.instance]).await.map_err(unavailable)?;
		super::multipart::state::commit_operation(service, tx, operation).await?;
		return Err(s3s::s3_error!(OperationAborted));
	}
	if let Err(error) = super::client_auth::check(&tx, operation).await {
		if error.code() == &s3s::S3ErrorCode::AccessDenied {
			tx.execute(
				"UPDATE mutation_attempt SET request_phase='rejected',verification_state='terminal_error',native_result=COALESCE(native_result,'{}')||'{\"error\":\"ClientAccessDenied\"}'::jsonb,updated_at=clock_timestamp() WHERE id=$1 AND dispatch_token=$2 AND worker_owner=$3 AND request_phase IN ('publish_armed','staging')",
				&[&attempt, &token, &service.instance],
			).await.map_err(unavailable)?;
			super::multipart::state::commit_operation(service, tx, operation).await?;
		}
		return Err(error);
	}
	let count = tx
		.execute(
			r#"UPDATE mutation_attempt m
		   SET request_phase='publish_dispatched',updated_at=clock_timestamp()
		   WHERE m.id=$1 AND m.dispatch_token=$2 AND m.worker_owner=$3
		     AND (m.request_phase='publish_armed' OR (m.request_phase='staging' AND m.completion_authorized))
		     AND m.worker_lease_until>clock_timestamp()
		     AND EXISTS (
		       SELECT 1 FROM source_connection s
		       JOIN backend_credential c ON c.profile_id=s.credential_id
		       JOIN bucket_source b ON b.source_id=s.id
		       JOIN operation o ON o.bucket_id=b.bucket_id
		       WHERE s.id=m.source_id AND o.id=m.operation_id
		         AND s.config_generation=m.config_generation AND c.generation=m.credential_generation
		         AND s.applied_config_generation=s.config_generation AND s.applied_credential_generation=c.generation
		         AND NOT s.deleted AND NOT c.deleted AND b.desired_enabled AND b.applied_state='active'
		     )"#,
			&[&attempt, &token, &service.instance],
		)
		.await
		.map_err(unavailable)?;

	if count != 1 {
		return Err(s3s::s3_error!(OperationAborted));
	}
	super::multipart::state::commit_operation(service, tx, operation).await
}

pub async fn rejected(service: &ObjectService, attempt: Uuid, token: i64, code: &str) -> s3s::S3Result<()> {
	let evidence = serde_json::json!({"error":code});
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let row=tx.query_opt("UPDATE mutation_attempt SET request_phase='rejected',verification_state='terminal_error',native_result=COALESCE(native_result,'{}')||$3,updated_at=clock_timestamp() WHERE id=$1 AND dispatch_token=$2 AND request_phase IN ('create_dispatched','publish_armed','publish_dispatched') RETURNING operation_id", &[&attempt,&token,&evidence]).await.map_err(unavailable)?;
	if let Some(row) = row {
		super::multipart::state::capture_operation(service, &tx, row.get(0)).await?;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}

pub async fn ready(service: &ObjectService, operation: Uuid) -> s3s::S3Result<()> {
	let kind: String = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one("SELECT kind FROM operation WHERE id=$1", &[&operation])
		.await
		.map_err(unavailable)?
		.get(0);
	if matches!(kind.as_str(), "delete" | "delete_version") {
		return super::delete_state::ready(service, operation).await;
	}
	let attempts = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query(
			"SELECT id FROM mutation_attempt WHERE operation_id=$1 AND request_phase='native_completed'",
			&[&operation],
		)
		.await
		.map_err(unavailable)?;
	for row in attempts {
		attach(service, operation, row.get(0)).await?;
	}
	Ok(())
}

pub async fn pending(service: &ObjectService) -> s3s::S3Result<()> {
	// Repair and native-current reselection reuse the immutable logical operation.
	// Its earlier convergence does not settle a later native transport receipt.
	let operations=service.pools.background.get().await.map_err(unavailable)?.query("SELECT o.id FROM operation o WHERE o.result_revision_id IS NOT NULL AND o.state IN ('committed','replicating','converged') AND EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=o.id AND m.request_phase='native_completed' AND m.verification_state IN ('completed_transport','completed_local_absence')) ORDER BY o.updated_at,o.id LIMIT 8",&[]).await.map_err(unavailable)?;
	for operation in operations {
		ready(service, operation.get(0)).await?;
	}
	Ok(())
}

async fn attach(service: &ObjectService, operation: Uuid, attempt: Uuid) -> s3s::S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	// The same row serializes prepare: publishing a terminal mapping and releasing
	// the pending guard cannot race a successor's head selection.
	tx.query_opt(
		"SELECT l.token FROM object_lease l JOIN operation o ON o.bucket_id=l.bucket_id AND o.key_bytes=l.key_bytes WHERE o.id=$1 FOR UPDATE OF l",
		&[&operation],
	)
	.await
	.map_err(unavailable)?;
	let op = tx
		.query_one("SELECT result_revision_id FROM operation WHERE id=$1 FOR UPDATE", &[&operation])
		.await
		.map_err(unavailable)?;
	let Some(revision) = op.get::<_, Option<Uuid>>(0) else {
		return Ok(());
	};
	let Some(row)=tx.query_opt("SELECT m.source_id,m.native_result,r.bytes_count,r.sha256,r.logical_etag,r.metadata,m.config_generation,m.credential_generation FROM mutation_attempt m JOIN object_revision r ON r.id=$2 WHERE m.id=$1 AND m.operation_id=$3 AND m.request_phase='native_completed' AND m.verification_state='completed_transport' FOR UPDATE OF m", &[&attempt,&revision,&operation]).await.map_err(unavailable)? else{return Ok(());};
	let source: Uuid = row.get(0);
	let receipt: serde_json::Value = row.get(1);
	let facts = &receipt["facts"];
	if facts["size"] != row.get::<_, i64>(2)
		|| facts["sha256"] != serde_json::json!(row.get::<_, Vec<u8>>(3))
		|| facts["etag"] != row.get::<_, String>(4)
		|| facts["properties"] != row.get::<_, serde_json::Value>(5)
	{
		return Err(s3s::s3_error!(OperationAborted));
	}
	let current:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id WHERE s.id=$1 AND s.config_generation=$2 AND c.generation=$3 AND s.applied_config_generation=s.config_generation AND s.applied_credential_generation=c.generation AND NOT s.deleted AND NOT c.deleted)", &[&source,&row.get::<_,i64>(6),&row.get::<_,i64>(7)]).await.map_err(unavailable)?.get(0);
	let head: bool = tx
		.query_one("SELECT EXISTS(SELECT 1 FROM object_head WHERE head_revision_id=$1)", &[&revision])
		.await
		.map_err(unavailable)?
		.get(0);
	let version = receipt["nativeVersion"].as_str().map(str::to_owned);
	let etag = receipt["nativeEtag"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let state = if !current {
		"indeterminate"
	} else if !head && version.as_deref().is_none_or(|v| v == "null") {
		"stale"
	} else {
		"verified"
	};
	tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,verified_size,verified_hash,state,last_verified) SELECT id,$2,logical_version_id,$3,$4,bytes_count,sha256,$5,clock_timestamp() FROM object_revision WHERE id=$1 ON CONFLICT(revision_id,source_id) DO UPDATE SET native_version_id=excluded.native_version_id,native_etag=excluded.native_etag,verified_size=excluded.verified_size,verified_hash=excluded.verified_hash,state=excluded.state,last_verified=excluded.last_verified", &[&revision,&source,&version,&etag,&state]).await.map_err(unavailable)?;
	tx.execute(
		"UPDATE mutation_attempt SET request_phase='completed',verification_state=$2,updated_at=clock_timestamp() WHERE id=$1",
		&[&attempt, &state],
	)
	.await
	.map_err(unavailable)?;
	if state == "verified" {
		crate::state::aliases::record(&tx, revision, source, version.as_deref(), Some(etag))
			.await
			.map_err(unavailable)?;
		crate::state::jobs::receipt(&tx, attempt, revision, source, "repair")
			.await
			.map_err(unavailable)?;
		crate::state::aliases::reselect(&tx, revision, source).await.map_err(unavailable)?;
	}
	tx.execute("UPDATE operation o SET state='converged',record_version=record_version+1 WHERE id=$1 AND state IN ('committed','replicating') AND NOT EXISTS(SELECT 1 FROM bucket_source b WHERE b.bucket_id=o.bucket_id AND b.desired_enabled AND b.applied_state IN ('active','initializing') AND NOT EXISTS(SELECT 1 FROM replica_state r WHERE r.revision_id=o.result_revision_id AND r.source_id=b.source_id AND r.state='verified')) AND NOT EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=o.id AND m.request_phase IN ('publish_armed','publish_dispatched','native_completed'))", &[&operation]).await.map_err(unavailable)?;
	let payload = serde_json::to_vec(&serde_json::json!({"schemaVersion":1,"operationId":operation,"revisionId":revision,"sourceId":source,"state":state}))
		.map_err(unavailable)?;
	crate::state::outbox::insert(
		&tx,
		&crate::state::types::Event {
			id: Uuid::new_v4(),
			producer: attempt,
			kind: "ReplicaStateChanged",
			payload: &payload,
		},
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}
