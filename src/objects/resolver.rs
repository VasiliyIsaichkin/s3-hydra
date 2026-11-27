use super::{
	ObjectService, inventory,
	model::{PayloadFacts, VerifiedReplica, unavailable},
	state,
};
use crate::state::types::Lease;
use std::sync::Arc;
use uuid::Uuid;

/// Recover known local attempts only. Readback equality cannot fence a late PUT.
pub async fn pending(service: &Arc<ObjectService>) -> s3s::S3Result<()> {
	if !service.management.recovery.permits_native_background() {
		return Ok(());
	}
	let Some(_admission) = service.management.lifecycle.admit() else {
		return Ok(());
	};
	crate::state::native_receipts::restore(&service.pools.background, 4)
		.await
		.map_err(unavailable)?;
	crate::state::auxiliary_receipts::restore_with_context(&service.pools.background, 4, service.management.peer_context)
		.await
		.map_err(unavailable)?;
	crate::state::body_leases::reap(&service.pools.background).await.map_err(unavailable)?;
	super::settlement::pending(service).await?;
	super::staging_reaper::pending(service).await?;
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	// Keep fairness between expired objects; within one object, a durable receipt
	// can publish known bytes while an unrelated unknown copy remains quarantined.
	let row=tx.query_opt("SELECT l.operation_id,l.bucket_id,l.key_bytes,l.token,m.id,m.source_id,m.request_phase,m.native_upload_id,m.expected_native_state,m.native_result,m.config_generation,m.credential_generation,o.kind,m.dispatch_token FROM object_lease l JOIN operation o ON o.id=l.operation_id JOIN mutation_attempt m ON m.operation_id=o.id WHERE l.expires_at<=clock_timestamp() AND o.state IN ('prepared','indeterminate') AND m.request_phase IN ('prepared','staging','create_dispatched','publish_dispatched','native_completed') AND (NOT(m.expected_native_state ? 'clientMultipart') OR m.verify_until IS NULL OR m.verify_until<=clock_timestamp()) ORDER BY l.expires_at,CASE WHEN m.request_phase='native_completed' AND m.native_result IS NOT NULL OR m.native_result ? 'multipartTransport' THEN 0 ELSE 1 END,m.updated_at,m.id FOR UPDATE OF l,m SKIP LOCKED LIMIT 1", &[]).await.map_err(unavailable)?;
	let Some(row) = row else { return Ok(()) };
	let lease = Lease {
		operation: row.get(0),
		bucket: row.get(1),
		key: row.get(2),
		owner: service.instance,
		token: row.get::<_, i64>(3) + 1,
		dispatch_token: row.get(13),
	};
	let attempt: Uuid = row.get(4);
	let source_id: Uuid = row.get(5);
	let phase: String = row.get(6);
	let upload: Option<String> = row.get(7);
	let expected: serde_json::Value = row.get(8);
	let receipt: Option<serde_json::Value> = row.get(9);
	let config: i64 = row.get(10);
	let credential: i64 = row.get(11);
	let kind: String = row.get(12);
	tx.execute(
		"UPDATE object_lease SET owner_instance=$2,token=$3,expires_at=clock_timestamp()+interval '60 seconds' WHERE operation_id=$1",
		&[&lease.operation, &lease.owner, &lease.token],
	)
	.await
	.map_err(unavailable)?;
	tx.execute("UPDATE mutation_attempt SET lease_token=$2 WHERE id=$1", &[&attempt, &lease.token])
		.await
		.map_err(unavailable)?;
	tx.commit().await.map_err(unavailable)?;
	drop(db);
	let _renewal = state::renew(service.clone(), lease.clone());
	if phase == "prepared" {
		state::failed(service, &lease).await?;
		return Ok(());
	}
	let source = service
		.registry
		.sources(service, lease.bucket)
		.await?
		.into_iter()
		.find(|s| s.id == source_id && s.config == config && s.credential == credential)
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let key = String::from_utf8(lease.key.clone()).map_err(unavailable)?;
	if expected.get("clientMultipart").is_some() && phase == "publish_dispatched" {
		if receipt.as_ref().is_some_and(|r| r.get("multipartTransport").is_some()) {
			return super::multipart::recover_complete(service, &lease, attempt, &source).await;
		}
		// Preserve unknown physical Complete. Equality of the current object cannot
		// establish that this dispatched request has ended.
		crate::state::operations::mark_indeterminate(&service.pools.foreground, &lease)
			.await
			.map_err(unavailable)?;
		return Ok(());
	}
	if phase == "native_completed" && matches!(kind.as_str(), "delete" | "delete_version") && receipt.is_some() {
		super::delete_confirmation::recover(service, lease.operation, attempt).await?;
		let receipt: serde_json::Value = service
			.pools
			.background
			.get()
			.await
			.map_err(unavailable)?
			.query_one("SELECT native_result FROM mutation_attempt WHERE id=$1", &[&attempt])
			.await
			.map_err(unavailable)?
			.get(0);
		service
			.pools
			.background
			.get()
			.await
			.map_err(unavailable)?
			.execute(
				"UPDATE operation SET state='prepared' WHERE id=$1 AND state='indeterminate'",
				&[&lease.operation],
			)
			.await
			.map_err(unavailable)?;
		let copy = super::delete_state::Receipt {
			attempt,
			source: source_id,
			config,
			credential,
			version: receipt["versionId"].as_str().map(str::to_owned),
			marker: receipt["deleteMarker"].as_bool().unwrap_or(false),
			absent: receipt["knownAbsent"].as_bool().unwrap_or(false),
		};
		super::delete_state::commit(service, &lease, &copy).await?;
		super::delete_state::ready(service, lease.operation).await?;
		return Ok(());
	}
	if matches!(phase.as_str(), "staging" | "create_dispatched")
		&& let Some(upload) = upload
	{
		use aws_sdk_s3::error::ProvideErrorMetadata;
		let aborted = source
			.native
			.client
			.abort_multipart_upload()
			.bucket(&source.native.descriptor.bucket)
			.key(&key)
			.upload_id(upload)
			.send()
			.await;
		if aborted.is_ok()
			|| aborted
				.as_ref()
				.is_err_and(|e| e.as_service_error().and_then(|e| e.code()) == Some("NoSuchUpload"))
		{
			state::phase(service, attempt, "aborted", None).await?;
			state::failed(service, &lease).await?;
			return Ok(());
		}
	}
	if phase == "native_completed"
		&& kind == "put"
		&& let Some(receipt) = &receipt
	{
		let facts: PayloadFacts = serde_json::from_value(receipt["facts"].clone()).map_err(unavailable)?;
		let copy = VerifiedReplica {
			verification_token: None,
			attempt,
			source: source_id,
			native_etag: receipt["nativeEtag"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.into(),
			native_version: receipt["nativeVersion"].as_str().map(str::to_owned),
			config_generation: config,
			credential_generation: credential,
		};
		// A durable transport receipt proves that the native call ended, unlike a
		// coincidental matching HEAD/GET. Confirm the payload is still available.
		let (read, etag, version, _) = match inventory::read_selected(&source, &key, service, copy.native_version.as_deref()).await {
			Ok(value) => value,
			Err(_) => {
				// Preserve the transport receipt. A failed availability check neither
				// disproves it nor authorizes another publish. Rotate to other receipts.
				let mut db = service.pools.background.get().await.map_err(unavailable)?;
				let tx = db.transaction().await.map_err(unavailable)?;
				crate::state::operations::lock_lease(&tx, &lease).await.map_err(unavailable)?;
				tx.execute(
					"UPDATE mutation_attempt SET updated_at=clock_timestamp() WHERE id=$1 AND lease_token=$2",
					&[&attempt, &lease.token],
				)
				.await
				.map_err(unavailable)?;
				tx.execute(
					"UPDATE operation SET state='indeterminate',record_version=record_version+1 WHERE id=$1 AND state='prepared'",
					&[&lease.operation],
				)
				.await
				.map_err(unavailable)?;
				tx.execute(
					"UPDATE object_lease SET expires_at=clock_timestamp()+interval '250 milliseconds',phase='receipt_source_unavailable' WHERE operation_id=$1 AND token=$2",
					&[&lease.operation, &lease.token],
				)
				.await
				.map_err(unavailable)?;
				return crate::state::commit(tx).await.map_err(unavailable);
			}
		};
		if read.sha256 == facts.sha256 && read.size == facts.size && etag == copy.native_etag && version == copy.native_version {
			service
				.pools
				.foreground
				.get()
				.await
				.map_err(unavailable)?
				.execute(
					"UPDATE operation SET state='prepared' WHERE id=$1 AND state='indeterminate'",
					&[&lease.operation],
				)
				.await
				.map_err(unavailable)?;
			state::commit_verified(service, &lease, &facts, &copy).await?;
			return Ok(());
		}
	}
	let mut evidence = serde_json::json!({"resolution":"physical_outcome_not_proved","retryBlocked":true});
	let mut verification = "pending_physical_outcome";
	if phase == "publish_dispatched"
		&& kind == "put"
		&& let Ok((facts, etag, version, _)) = inventory::read(&source, &key, service).await
	{
		let matches = expected["sha256"] == serde_json::json!(facts.sha256)
			&& expected["size"] == facts.size
			&& expected["properties"] == serde_json::to_value(&facts.properties).map_err(unavailable)?;
		if matches {
			verification = "readback_matches_pending";
		}
		evidence = serde_json::json!({"resolution":"readback_only","matchesExpected":matches,"nativeEtag":etag,"nativeVersion":version,"retryBlocked":true});
	}
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	crate::state::operations::lock_lease(&tx, &lease).await.map_err(unavailable)?;
	tx.execute("UPDATE mutation_attempt SET verification_state=$2,native_result=CASE WHEN request_phase='native_completed' THEN native_result ELSE $3 END,updated_at=clock_timestamp() WHERE id=$1 AND lease_token=$4", &[&attempt,&verification,&evidence,&lease.token]).await.map_err(unavailable)?;
	tx.execute(
		"UPDATE operation SET state='indeterminate',record_version=record_version+1 WHERE id=$1 AND state='prepared'",
		&[&lease.operation],
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp()+CASE WHEN EXISTS(SELECT 1 FROM mutation_attempt WHERE operation_id=$1 AND id<>$3 AND ((request_phase='native_completed' AND native_result IS NOT NULL) OR native_result ? 'multipartTransport')) THEN interval '250 milliseconds' ELSE interval '30 seconds' END,phase='indeterminate' WHERE operation_id=$1 AND token=$2",
		&[&lease.operation, &lease.token, &attempt],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}
