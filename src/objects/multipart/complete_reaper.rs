use super::{
	super::{ObjectService, model::unavailable},
	part_state,
};
use s3s::S3Result;
use uuid::Uuid;

pub async fn pending(service: &ObjectService) -> S3Result<()> {
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let row=tx.query_opt("SELECT o.id,u.logical_upload_id FROM multipart_upload u JOIN operation o ON o.id=u.completion_operation_id JOIN object_lease l ON l.bucket_id=o.bucket_id AND l.key_bytes=o.key_bytes WHERE hydra_mpu_owned(u.logical_upload_id,true) AND u.state IN ('completing','completed') AND (EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=o.id AND m.request_phase='publish_armed' AND m.worker_lease_until<=clock_timestamp()) OR o.result_revision_id IS NULL AND NOT EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=o.id AND m.request_phase NOT IN ('rejected','aborted'))) ORDER BY u.last_activity_at FOR UPDATE OF l,o SKIP LOCKED LIMIT 1",&[]).await.map_err(unavailable)?;
	let Some(row) = row else {
		return Ok(());
	};
	let operation: Uuid = row.get(0);
	let upload: Uuid = row.get(1);
	tx.query_one(
		"SELECT logical_upload_id FROM multipart_upload WHERE logical_upload_id=$1 FOR UPDATE",
		&[&upload],
	)
	.await
	.map_err(unavailable)?;
	// Only an unused expired grant can be revoked. Dispatched Complete remains
	// unresolved until a terminal receipt; expiry is not physical cancellation.
	tx.execute("UPDATE mutation_attempt SET request_phase='rejected',completion_authorized=false,verification_state='terminal_error',native_result=jsonb_build_object('error','ExpiredCompletionGrant'),updated_at=clock_timestamp() WHERE operation_id=$1 AND request_phase='publish_armed' AND worker_lease_until<=clock_timestamp()",&[&operation]).await.map_err(unavailable)?;
	let terminal:bool=tx.query_one("SELECT result_revision_id IS NULL AND NOT EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=o.id AND m.request_phase NOT IN ('rejected','aborted')) FROM operation o WHERE o.id=$1",&[&operation]).await.map_err(unavailable)?.get(0);
	if terminal {
		tx.execute(
			"UPDATE operation SET state='failed',updated_at=clock_timestamp(),record_version=record_version+1 WHERE id=$1",
			&[&operation],
		)
		.await
		.map_err(unavailable)?;
		tx.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp(),phase='failed' WHERE operation_id=$1",
			&[&operation],
		)
		.await
		.map_err(unavailable)?;
		tx.execute("UPDATE multipart_upload SET state='paused',completion_operation_id=NULL,completion_manifest_digest=NULL,last_activity_at=clock_timestamp() WHERE logical_upload_id=$1 AND state='completing'",&[&upload]).await.map_err(unavailable)?;
		part_state::refresh(&tx, upload).await?;
	}
	super::state::commit(service, tx, upload, None).await
}
