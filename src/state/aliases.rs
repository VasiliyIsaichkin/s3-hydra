use super::{Result, StateError};
use deadpool_postgres::Transaction;
use uuid::Uuid;

pub async fn record(tx: &Transaction<'_>, revision: Uuid, source: Uuid, version: Option<&str>, etag: Option<&str>) -> Result<()> {
	let Some(version) = version else {
		return Ok(());
	};
	if version.is_empty() {
		return Err(StateError::Conflict);
	}
	if version == "null" {
		tx.execute(
			r#"UPDATE native_version_alias a SET state='stale' FROM object_revision old,object_revision new
		 WHERE a.revision_id=old.id AND new.id=$1 AND a.source_id=$2 AND a.native_version_id='null'
		 AND old.key_bytes=new.key_bytes AND a.revision_id<>new.id AND a.state='verified'"#,
			&[&revision, &source],
		)
		.await?;
	}
	tx.execute(
		r#"INSERT INTO native_version_alias(id,revision_id,source_id,native_version_id,native_etag)
	 SELECT $1,$2,$3,$4,$5 WHERE NOT EXISTS(SELECT 1 FROM native_version_alias
	 WHERE revision_id=$2 AND source_id=$3 AND native_version_id=$4 AND state='verified')"#,
		&[&Uuid::new_v4(), &revision, &source, &version, &etag],
	)
	.await?;
	Ok(())
}

/// Historical publication changes native current. Reselect the existing logical
/// head through ordinary S3 data operations; it is not a new logical version.
pub async fn reselect(tx: &Transaction<'_>, published: Uuid, source: Uuid) -> Result<()> {
	tx.execute(
		r#"INSERT INTO repair_job(id,revision_id,destination_source_id,kind,blocked_reason,work_origin)
	 SELECT gen_random_uuid(),h.head_revision_id,$2,'select_current','native_selection',CASE WHEN EXISTS(
	 SELECT 1 FROM peer_local_state p JOIN object_revision current ON current.id=h.head_revision_id
	 WHERE p.enabled AND (current.origin_site IS DISTINCT FROM p.site_id OR EXISTS(SELECT 1 FROM head_resolution s WHERE s.resolution_id=h.selection_revision_id))) THEN 'peer_resolution' ELSE 'incoming' END
	 FROM object_revision old JOIN object_head h ON h.bucket_id=old.bucket_id AND h.key_bytes=old.key_bytes
	 WHERE old.id=$1 AND h.state IN ('live','deleted') AND (h.head_revision_id<>old.id OR EXISTS(
	 SELECT 1 FROM operation pending JOIN object_finalization f ON f.operation_id=pending.id
	 WHERE pending.bucket_id=old.bucket_id AND pending.key_hash=old.key_hash AND pending.key_bytes=old.key_bytes
	 AND pending.result_revision_id IS NULL AND pending.state IN ('prepared','indeterminate')
	 AND pending.policy_context->>'effectiveVersioning'='enabled'))
	 ON CONFLICT(revision_id,destination_source_id,kind) DO UPDATE SET state=CASE WHEN repair_job.state='leased' THEN 'leased' ELSE 'ready' END,blocked_reason='native_selection',
	 recheck_requested=repair_job.state='leased',next_attempt_at=clock_timestamp(),lease_owner=CASE WHEN repair_job.state='leased' THEN repair_job.lease_owner END,lease_until=CASE WHEN repair_job.state='leased' THEN repair_job.lease_until END
	 WHERE repair_job.state IN ('complete','ready','blocked','leased')"#,
		&[&published, &source],
	)
	.await?;
	Ok(())
}

/// Move outstanding native selection obligations along with a new logical head.
/// A receipt may arrive after a successor's native PUT but before its PG commit.
pub async fn head_changed(tx: &Transaction<'_>, revision: Uuid, operation: Uuid) -> Result<()> {
	tx.execute(
		r#"WITH affected AS (
	 SELECT j.destination_source_id AS source_id FROM repair_job j JOIN object_revision old ON old.id=j.revision_id
	 JOIN object_revision new ON new.id=$1 WHERE old.bucket_id=new.bucket_id AND old.key_hash=new.key_hash
	 AND old.key_bytes=new.key_bytes AND j.kind='select_current' AND j.state IN ('ready','leased','blocked')
	 UNION
	 SELECT m.source_id FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id
	 JOIN object_revision new ON new.id=$1 WHERE o.bucket_id=new.bucket_id AND o.key_hash=new.key_hash AND o.key_bytes=new.key_bytes
	 AND o.id<>$2 AND o.result_revision_id IS DISTINCT FROM new.id AND (m.request_phase IN ('publish_armed','publish_dispatched','native_completed')
	 OR (m.completion_authorized AND m.request_phase IN ('create_dispatched','staging')))
	 ) INSERT INTO repair_job(id,revision_id,destination_source_id,kind,blocked_reason,work_origin)
	 SELECT gen_random_uuid(),$1,source_id,'select_current','overlapping_publication',CASE WHEN EXISTS(
	 SELECT 1 FROM peer_local_state p JOIN object_revision current ON current.id=$1
	 JOIN object_head h ON h.bucket_id=current.bucket_id AND h.key_bytes=current.key_bytes
	 WHERE p.enabled AND (current.origin_site IS DISTINCT FROM p.site_id OR EXISTS(SELECT 1 FROM head_resolution s WHERE s.resolution_id=h.selection_revision_id))) THEN 'peer_resolution' ELSE 'incoming' END FROM affected
	 ON CONFLICT(revision_id,destination_source_id,kind) DO UPDATE SET state=CASE WHEN repair_job.state='leased' THEN 'leased' ELSE 'ready' END,next_attempt_at=clock_timestamp(),
	 blocked_reason='overlapping_publication',recheck_requested=repair_job.state='leased',lease_owner=CASE WHEN repair_job.state='leased' THEN repair_job.lease_owner END,lease_until=CASE WHEN repair_job.state='leased' THEN repair_job.lease_until END
	 WHERE repair_job.state IN ('complete','ready','blocked','leased')"#,
		&[&revision, &operation],
	)
	.await?;
	Ok(())
}
