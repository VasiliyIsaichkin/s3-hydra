use super::{ObjectService, model::unavailable, registry::Source, repair_state::Prepared};
use crate::state::types::JobLease;
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use s3s::S3Result;

/// An immutable identity already selected by native HEAD needs no extra copy.
/// Matching ETags alone, including mutable null slots, do not qualify.
pub async fn current(service: &ObjectService, prepared: &Prepared, job: &JobLease, source: &Source, head: &HeadObjectOutput) -> S3Result<bool> {
	let Some(version) = head.version_id().filter(|v| !v.is_empty() && *v != "null") else {
		return Ok(false);
	};
	let Some(etag) = head.e_tag() else {
		return Ok(false);
	};
	let Some(size) = head.content_length() else {
		return Ok(false);
	};
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	crate::state::operations::lock_lease(&tx, &prepared.lease).await.map_err(unavailable)?;
	let changed = tx
		.execute(
			r#"UPDATE repair_job j SET state=CASE WHEN recheck_requested THEN 'ready' ELSE 'complete' END,blocked_reason=CASE WHEN recheck_requested THEN 'late_publication_recheck' END,next_attempt_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL
		WHERE j.id=$1 AND j.lease_owner=$2 AND j.lease_token=$3 AND j.state='leased' AND j.lease_until>clock_timestamp()
		AND j.kind='select_current' AND j.destination_source_id=$4 AND EXISTS(
		SELECT 1 FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id
		JOIN replica_state s ON s.revision_id=r.id AND s.source_id=$4
		JOIN source_connection c ON c.id=s.source_id JOIN backend_credential k ON k.profile_id=c.credential_id
		WHERE r.id=j.revision_id AND h.state='live' AND r.bytes_count=$7 AND s.state='verified'
		AND c.config_generation=$8 AND k.generation=$9 AND NOT c.deleted AND NOT k.deleted
		AND ((s.native_version_id=$5 AND s.native_etag=$6) OR EXISTS(
		SELECT 1 FROM native_version_alias a WHERE a.revision_id=r.id AND a.source_id=s.source_id
		AND a.state='verified' AND a.native_version_id=$5 AND a.native_etag=$6)))"#,
			&[
				&job.id,
				&job.owner,
				&job.token,
				&source.id,
				&version,
				&etag,
				&size,
				&source.config,
				&source.credential,
			],
		)
		.await
		.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)?;
	Ok(changed == 1)
}
