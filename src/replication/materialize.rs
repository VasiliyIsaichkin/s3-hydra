use super::journal::Context;
use crate::state::{Result, StateError};
use tokio_postgres::Transaction;
use uuid::Uuid;

/// Availability is derived from exact known copy facts, not a new logical PUT.
pub async fn availability(tx: &Transaction<'_>, bucket: Uuid, key: &[u8]) -> Result<()> {
	tx.execute("UPDATE object_head h SET state=CASE WHEN EXISTS(SELECT 1 FROM replica_state p WHERE p.revision_id=r.id AND p.state='verified' AND p.verified_hash=r.sha256 AND p.verified_size=r.bytes_count) THEN 'live' ELSE 'payload_lost' END FROM object_revision r WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.id=h.head_revision_id AND r.kind='put' AND h.state IN ('live','payload_lost') AND EXISTS(SELECT 1 FROM bucket_source b WHERE b.bucket_id=h.bucket_id AND b.desired_enabled AND b.applied_state='active') AND NOT EXISTS(SELECT 1 FROM bucket_source b LEFT JOIN replica_state p ON p.source_id=b.source_id AND p.revision_id=r.id WHERE b.bucket_id=h.bucket_id AND b.desired_enabled AND b.applied_state='active' AND (p.revision_id IS NULL OR p.state='indeterminate' OR (p.state='verified' AND (p.verified_hash IS DISTINCT FROM r.sha256 OR p.verified_size IS DISTINCT FROM r.bytes_count))))", &[&bucket,&key]).await?;
	Ok(())
}

/// A late receipt can change native current after an earlier selection repair.
/// Requeue only this key/source; applying the journal never performs S3 I/O.
pub async fn late_publication(tx: &Transaction<'_>, revision: Uuid, source: Uuid) -> Result<()> {
	tx.execute("INSERT INTO repair_job(id,revision_id,destination_source_id,kind,work_origin,blocked_reason) SELECT gen_random_uuid(),h.head_revision_id,$2,'select_current','peer_resolution','late_peer_publication' FROM object_revision r JOIN object_head h ON h.bucket_id=r.bucket_id AND h.key_bytes=r.key_bytes JOIN bucket_source b ON b.bucket_id=h.bucket_id AND b.source_id=$2 WHERE r.id=$1 AND h.head_revision_id<>r.id AND h.state IN ('live','deleted') AND b.desired_enabled AND b.applied_state='active' ON CONFLICT(revision_id,destination_source_id,kind) DO UPDATE SET state=CASE WHEN repair_job.state='leased' THEN 'leased' ELSE 'ready' END,recheck_requested=repair_job.state='leased',next_attempt_at=clock_timestamp(),blocked_reason='late_peer_publication' WHERE repair_job.state IN ('complete','ready','blocked','leased')", &[&revision,&source]).await?;
	Ok(())
}

/// Only changed keys enter the durable queues; no S3 listing is involved.
pub async fn queue(tx: &Transaction<'_>, context: Context, bucket: Uuid, key: &[u8], selected: Uuid, incoming: &[Uuid], reselect: bool) -> Result<()> {
	let mut revisions = incoming.to_vec();
	revisions.push(selected);
	revisions.sort();
	revisions.dedup();
	let rows=tx.query("SELECT r.id,r.kind FROM object_revision r WHERE r.id=ANY($1) AND r.bucket_id=$2 AND r.key_bytes=$3 AND (r.id=$4 OR EXISTS(SELECT 1 FROM object_version v WHERE v.revision_id=r.id AND v.removed_at IS NULL))",&[&revisions,&bucket,&key,&selected]).await?;
	for row in rows {
		let revision: Uuid = row.get(0);
		let kind: String = row.get(1);
		if !matches!(kind.as_str(), "put" | "delete") {
			continue;
		}
		super::heads::execution(tx, context, revision).await?;
		tx.execute("INSERT INTO repair_job(id,revision_id,destination_source_id,kind,work_origin) SELECT gen_random_uuid(),$1,b.source_id,$3,'peer_resolution' FROM bucket_source b WHERE b.bucket_id=$2 AND b.desired_enabled AND b.applied_state='active' AND NOT EXISTS(SELECT 1 FROM replica_state s WHERE s.revision_id=$1 AND s.source_id=b.source_id AND s.state='verified') ON CONFLICT DO NOTHING",&[&revision,&bucket,&if kind=="delete"{"delete"}else{"repair"}]).await?;
	}
	if reselect {
		tx.execute("INSERT INTO repair_job(id,revision_id,destination_source_id,kind,work_origin,blocked_reason) SELECT gen_random_uuid(),$1,b.source_id,'select_current','peer_resolution','peer_selection' FROM bucket_source b WHERE b.bucket_id=$2 AND b.desired_enabled AND b.applied_state='active' ON CONFLICT(revision_id,destination_source_id,kind) DO UPDATE SET state=CASE WHEN repair_job.state='leased' THEN 'leased' ELSE 'ready' END,recheck_requested=repair_job.state='leased',next_attempt_at=clock_timestamp(),blocked_reason='peer_selection' WHERE repair_job.state IN ('complete','ready','blocked','leased')",&[&selected,&bucket]).await?;
	}
	Ok(())
}

/// Check before native dispatch only. A previously sent request retains its journal.
pub async fn guard(tx: &Transaction<'_>, attempt: Uuid) -> Result<()> {
	let mpu = tx
		.query_one(
			"SELECT expected_native_state->>'clientMultipart',mpu_owner_epoch,projection_generation=current_setting('hydra.projection_generation')::bigint FROM mutation_attempt WHERE id=$1",
			&[&attempt],
		)
		.await?;
	if !mpu.get::<_, bool>(2) {
		return Err(StateError::Conflict);
	}
	if let Some(upload) = mpu.get::<_, Option<String>>(0) {
		let upload = Uuid::parse_str(&upload).map_err(|_| StateError::Conflict)?;
		if !super::multipart_owner::permits(tx, upload, false).await? {
			return Err(StateError::Conflict);
		}
		let epoch: i64 = tx
			.query_one("SELECT owner_epoch FROM multipart_upload WHERE logical_upload_id=$1 FOR SHARE", &[&upload])
			.await?
			.get(0);
		if mpu.get::<_, Option<i64>>(1).is_some_and(|known| known != epoch) {
			return Err(StateError::Conflict);
		}
	}
	let row = tx
		.query_opt(
			"SELECT m.peer_background_guard,m.selection_guard,o.bucket_id,o.key_bytes FROM virtual_bucket v
			 JOIN operation o ON o.bucket_id=v.id JOIN mutation_attempt m ON m.operation_id=o.id
			 JOIN bucket_source b ON b.bucket_id=v.id AND b.source_id=m.source_id
			 WHERE m.id=$1 AND NOT v.deleted AND b.desired_enabled AND b.applied_state='active' FOR SHARE OF v,b",
			&[&attempt],
		)
		.await?
		.ok_or(StateError::Conflict)?;
	let bucket: Uuid = row.get(2);
	let key: Vec<u8> = row.get(3);
	if tx
		.query_one("SELECT EXISTS(SELECT 1 FROM bucket_barrier_slot WHERE bucket_id=$1)", &[&bucket])
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Conflict);
	}
	if row.get::<_, bool>(0) && !tx.query_one("SELECT hydra_background_allowed($1)", &[&bucket]).await?.get::<_, bool>(0) {
		return Err(StateError::Conflict);
	}
	if let Some(revision) = row.get::<_, Option<Uuid>>(1)
		&& tx
			.query_opt(
				"SELECT bucket_id FROM object_head WHERE bucket_id=$1 AND key_bytes=$2 AND head_revision_id=$3 AND state IN ('live','deleted') FOR SHARE",
				&[&bucket, &key, &revision],
			)
			.await?
			.is_none()
	{
		return Err(StateError::Conflict);
	}
	Ok(())
}
