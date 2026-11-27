use super::{ObjectService, model::unavailable, staging};
use aws_sdk_s3::error::ProvideErrorMetadata;
use std::sync::Arc;
use uuid::Uuid;

pub async fn pending(service: &Arc<ObjectService>) -> s3s::S3Result<()> {
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let row = tx
		.query_opt(
			r#"SELECT m.id,m.dispatch_token,m.source_id,m.config_generation,m.credential_generation,
		          m.native_upload_id,m.request_phase,o.bucket_id,o.key_bytes
		   FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id
		   WHERE m.worker_lease_until<=clock_timestamp()
		     AND NOT(m.expected_native_state ? 'clientMultipart')
		     AND m.request_phase IN ('prepared','create_dispatched','staging','publish_armed','abort_dispatched')
		     AND (m.request_phase<>'abort_dispatched' OR m.native_upload_id IS NOT NULL)
		     AND NOT EXISTS (
		       SELECT 1 FROM object_lease l WHERE l.operation_id=o.id AND l.expires_at>clock_timestamp()
		     )
		   ORDER BY m.worker_lease_until,m.id FOR UPDATE OF m SKIP LOCKED LIMIT 1"#,
			&[],
		)
		.await
		.map_err(unavailable)?;
	let Some(row) = row else {
		return Ok(());
	};
	let attempt: Uuid = row.get(0);
	let token: i64 = row.get(1);
	let source_id: Uuid = row.get(2);
	let config: i64 = row.get(3);
	let credential: i64 = row.get(4);
	let upload: Option<String> = row.get(5);
	let phase: String = row.get(6);
	let bucket: Uuid = row.get(7);
	let key = String::from_utf8(row.get(8)).map_err(unavailable)?;

	// Revocation commits before native IO. publish_dispatched is never a candidate.
	tx.execute(
		r#"UPDATE mutation_attempt SET completion_authorized=false,request_phase='abort_dispatched',
		   worker_owner=$2,worker_lease_until=clock_timestamp()+interval '60 seconds',
		   verification_state='cleanup_pending',updated_at=clock_timestamp() WHERE id=$1"#,
		&[&attempt, &service.instance],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)?;
	drop(db);

	if let Some(upload) = upload {
		let result = abort(service, bucket, source_id, config, credential, &key, &upload).await;
		if result.is_ok() {
			staging::aborted(service, attempt, token).await?;
		}
		return result;
	}

	if matches!(phase.as_str(), "prepared" | "publish_armed") {
		staging::aborted(service, attempt, token).await?;
		return Ok(());
	}

	// A lost Create reply does not identify an upload. Keep the obligation visible;
	// a late pure Create receipt may add the exact ID without restoring permission.
	service.pools.background.get().await.map_err(unavailable)?.execute(
		"UPDATE mutation_attempt SET verification_state='cleanup_unknown',updated_at=clock_timestamp() WHERE id=$1 AND request_phase='abort_dispatched' AND native_upload_id IS NULL",
		&[&attempt],
	).await.map_err(unavailable)?;
	Ok(())
}

async fn abort(service: &ObjectService, bucket: Uuid, source: Uuid, config: i64, credential: i64, key: &str, upload: &str) -> s3s::S3Result<()> {
	let source = service
		.registry
		.load(service, bucket, true)
		.await?
		.into_iter()
		.find(|s| s.id == source && s.config == config && s.credential == credential)
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let result = source
		.native
		.client
		.abort_multipart_upload()
		.bucket(&source.native.descriptor.bucket)
		.key(key)
		.upload_id(upload)
		.send()
		.await;
	if result.is_err_and(|e| e.code() != Some("NoSuchUpload")) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}

	let absent = source
		.native
		.client
		.list_parts()
		.bucket(&source.native.descriptor.bucket)
		.key(key)
		.upload_id(upload)
		.send()
		.await
		.is_err_and(|e| e.code() == Some("NoSuchUpload"));
	if !absent {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}

	Ok(())
}
