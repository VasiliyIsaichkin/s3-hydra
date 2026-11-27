use super::{
	super::{ObjectService, model::unavailable},
	state,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use s3s::{S3Request, S3Result, dto::*};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

pub async fn abort(service: Arc<ObjectService>, req: S3Request<AbortMultipartUploadInput>, bucket: Uuid) -> S3Result<AbortMultipartUploadOutput> {
	let auth = state::authorization(&req)?;
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let session = state::lock(&tx, &auth, bucket, &req.input.key, &req.input.upload_id, "multipart_write").await?;
	if session.closed {
		return Err(s3s::s3_error!(OperationAborted, "MultipartHandoffInProgress"));
	}
	if matches!(session.state.as_str(), "completing" | "completed") {
		return Err(s3s::s3_error!(OperationAborted));
	}
	if !matches!(session.state.as_str(), "aborting" | "aborted") {
		tx.execute(
			"UPDATE multipart_upload SET state='aborting',generation=generation+1,last_activity_at=clock_timestamp() WHERE logical_upload_id=$1 AND generation=$2",
			&[&session.id, &session.generation],
		)
		.await
		.map_err(unavailable)?;
		tx.execute("UPDATE multipart_source SET state=CASE WHEN state='prepared' THEN 'rejected' WHEN native_upload_id IS NOT NULL THEN 'abort_pending' ELSE 'cleanup_unknown' END,next_attempt_at=clock_timestamp(),updated_at=clock_timestamp() WHERE upload_id=$1 AND state NOT IN ('aborted','rejected')",&[&session.id]).await.map_err(unavailable)?;
	}
	state::commit(&service, tx, session.id, None).await?;
	drop(db);
	for _ in 0..32 {
		if !clean_one(&service, Some(session.id)).await? {
			break;
		}
	}
	state::finish_cleanup(&service, session.id).await?;
	Ok(AbortMultipartUploadOutput::default())
}

pub async fn pending(service: &Arc<ObjectService>) -> S3Result<()> {
	if !service.management.is_writer() || !service.management.recovery.permits_native_background() {
		return Ok(());
	}
	let Some(_admission) = service.management.lifecycle.admit() else {
		return Ok(());
	};
	super::part_receipts::reap(service).await?;
	if super::handoff::pending(service).await.is_err() {
		eprintln!("multipart_handoff_pending");
	}
	if super::complete::pending(service).await.is_err() {
		eprintln!("multipart_completion_pending");
	}
	// A failed known Create has no object publication permission. Unknown native
	// IDs remain visible; matching a foreign upload by Key cannot establish ownership.
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let rows=tx.query("SELECT logical_upload_id,state FROM multipart_upload WHERE hydra_mpu_owned(logical_upload_id,false) AND ((state='creating' AND last_activity_at<clock_timestamp()-interval '60 seconds') OR (state='aborting' AND EXISTS(SELECT 1 FROM multipart_source s WHERE s.upload_id=logical_upload_id AND s.state IN ('prepared','create_dispatched','open','indeterminate')))) ORDER BY last_activity_at LIMIT 32 FOR UPDATE SKIP LOCKED",&[]).await.map_err(unavailable)?;
	for row in rows {
		let upload: Uuid = row.get(0);
		tx.execute(
			"UPDATE multipart_upload SET state='aborting',generation=generation+1 WHERE logical_upload_id=$1 AND state='creating'",
			&[&upload],
		)
		.await
		.map_err(unavailable)?;
		tx.execute("UPDATE multipart_source SET state=CASE WHEN state='prepared' THEN 'rejected' WHEN native_upload_id IS NULL THEN 'cleanup_unknown' ELSE 'abort_pending' END,updated_at=clock_timestamp() WHERE upload_id=$1 AND state IN ('prepared','create_dispatched','open','indeterminate')",&[&upload]).await.map_err(unavailable)?;
		if let Some(context) = service.management.peer_context {
			crate::replication::capture_multipart::session(&tx, context, upload)
				.await
				.map_err(unavailable)?;
		}
	}
	crate::state::commit(tx).await.map_err(unavailable)?;
	drop(db);
	clean_one(service, None).await?;
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	// A crash before any native dispatch leaves only rejected intents. There is
	// no clean_one candidate to drive their parent to its terminal state.
	let rows=tx.query("UPDATE multipart_upload u SET state='aborted',cleanup_state='clean',last_activity_at=clock_timestamp() WHERE u.logical_upload_id IN (SELECT p.logical_upload_id FROM multipart_upload p WHERE hydra_mpu_owned(p.logical_upload_id,false) AND p.state='aborting' AND NOT EXISTS(SELECT 1 FROM multipart_source s WHERE s.upload_id=p.logical_upload_id AND s.state NOT IN ('aborted','rejected')) AND NOT EXISTS(SELECT 1 FROM multipart_part_write w JOIN multipart_part_native n ON n.write_id=w.id WHERE w.upload_id=p.logical_upload_id AND n.state IN ('dispatched','indeterminate')) ORDER BY p.last_activity_at LIMIT 32 FOR UPDATE SKIP LOCKED) AND u.state='aborting' RETURNING u.logical_upload_id",&[]).await.map_err(unavailable)?;
	if let Some(context) = service.management.peer_context {
		for row in rows {
			crate::replication::capture_multipart::session(&tx, context, row.get(0))
				.await
				.map_err(unavailable)?;
		}
	}
	crate::state::commit(tx).await.map_err(unavailable)?;
	Ok(())
}

async fn clean_one(service: &ObjectService, only: Option<Uuid>) -> S3Result<bool> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let projection = crate::state::auxiliary_receipts::guard(&tx, None).await.map_err(unavailable)?;
	let row=tx.query_opt(
		r#"WITH candidate AS (
	 SELECT s.upload_id,s.source_id,s.generation FROM multipart_source s JOIN multipart_upload u ON u.logical_upload_id=s.upload_id
	 JOIN source_connection c ON c.id=s.source_id JOIN backend_credential k ON k.profile_id=c.credential_id
	 WHERE u.state IN ('aborting','completed') AND ($2::uuid IS NULL OR s.upload_id=$2) AND s.native_upload_id IS NOT NULL
	 AND hydra_mpu_owned(s.upload_id,false)
	 AND ((s.state='abort_pending' AND s.next_attempt_at<=clock_timestamp()) OR (s.state='cleanup_leased' AND s.lease_until<=clock_timestamp())
	 OR (s.state='cleanup_blocked' AND (s.cleanup_credential_generation IS DISTINCT FROM k.generation OR EXISTS(
	 SELECT 1 FROM capability_evidence e WHERE e.source_id=s.source_id AND e.config_generation=c.config_generation AND e.credential_generation=k.generation
	 AND e.operation='Multipart' AND e.feature='parallel_parts_list_complete_abort' AND e.state='supported' AND e.evidence_level='functional_positive' AND e.verified_at>s.updated_at))))
	 ORDER BY s.next_attempt_at,s.upload_id FOR UPDATE OF s SKIP LOCKED LIMIT 1)
	 UPDATE multipart_source s SET state='cleanup_leased',lease_owner=$1,lease_token=s.lease_token+1,lease_until=clock_timestamp()+interval '30 seconds',attempt_count=attempt_count+1
	 FROM candidate c,multipart_upload u WHERE s.upload_id=c.upload_id AND s.source_id=c.source_id AND s.generation=c.generation AND u.logical_upload_id=s.upload_id
	 RETURNING s.upload_id,s.source_id,s.generation,s.native_upload_id,s.config_generation,s.lease_token,u.bucket_id,u.key_bytes"#,
		&[&service.instance,&only]).await.map_err(unavailable)?;
	let Some(row) = row else { return Ok(false) };
	let upload: Uuid = row.get(0);
	let source_id: Uuid = row.get(1);
	let generation: i64 = row.get(2);
	let native: String = row.get(3);
	let config: i64 = row.get(4);
	let token: i64 = row.get(5);
	let _bucket: Uuid = row.get(6);
	let key = String::from_utf8(row.get(7)).map_err(unavailable)?;
	let receipt_key = crate::state::auxiliary_receipts::Key {
		kind: "abort",
		subject: upload,
		source: source_id,
		ordinal: token,
	};
	crate::state::auxiliary_receipts::prepare(
		&tx,
		receipt_key,
		projection,
		&serde_json::json!({"uploadGeneration":generation,"nativeUpload":native,"config":config,"bucket":_bucket,"key":key}),
	)
	.await
	.map_err(unavailable)?;
	state::commit(service, tx, upload, None).await?;
	drop(db);
	let source = super::cleanup_source::load(service, upload, source_id, config).await.ok();
	let mut credential = None;
	let outcome = if let Some(source) = source.filter(|s| s.projection == projection) {
		credential = Some(source.credential);
		tokio::time::timeout(Duration::from_secs(10), async {
			let aborted = source
				.native
				.client
				.abort_multipart_upload()
				.bucket(&source.native.descriptor.bucket)
				.key(&key)
				.upload_id(&native)
				.send()
				.await;
			if let Err(error) = aborted
				&& error.code() != Some("NoSuchUpload")
			{
				return Err(error.code() == Some("AccessDenied"));
			}
			match source
				.native
				.client
				.list_parts()
				.bucket(&source.native.descriptor.bucket)
				.key(&key)
				.upload_id(&native)
				.send()
				.await
			{
				Err(error) if error.code() == Some("NoSuchUpload") => Ok(()),
				Err(error) => Err(error.code() == Some("AccessDenied")),
				Ok(_) => Err(false),
			}
		})
		.await
		.unwrap_or(Err(false))
	} else {
		Err(false)
	};
	let (phase, error) = match outcome {
		Ok(()) => ("aborted", None),
		Err(true) => ("cleanup_blocked", Some("AccessDenied")),
		Err(false) => ("abort_pending", Some("CleanupUnconfirmed")),
	};
	crate::state::auxiliary_receipts::record(&service.pools.foreground, receipt_key, &serde_json::json!({"phase":phase,"error":error}))
		.await
		.map_err(unavailable)?;
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	tx.execute("UPDATE multipart_source SET state=$6,last_error=$7,cleanup_credential_generation=$8,next_attempt_at=clock_timestamp()+interval '5 seconds',updated_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL WHERE upload_id=$1 AND source_id=$2 AND generation=$3 AND lease_owner=$4 AND lease_token=$5 AND state='cleanup_leased'",
		&[&upload,&source_id,&generation,&service.instance,&token,&phase,&error,&credential]).await.map_err(unavailable)?;
	state::commit(service, tx, upload, None).await?;
	drop(db);
	state::finish_cleanup(service, upload).await?;
	Ok(true)
}
