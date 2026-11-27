//! Reclaim private export work. An expired import remains resumable.
use crate::state::{Result, database::Pool};
use uuid::Uuid;

pub async fn step(pool: &Pool) -> Result<bool> {
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	if !tx.query_one("SELECT pg_try_advisory_xact_lock(3829910791)", &[]).await?.get::<_, bool>(0) {
		return Ok(false);
	}
	let released=tx.execute("DELETE FROM hydra.snapshot_pin WHERE ctid IN (SELECT p.ctid FROM hydra.snapshot_pin p JOIN hydra.snapshot_grant g ON p.pin_id=g.id JOIN hydra.snapshot_checkpoint_ack a ON a.grant_id=g.id WHERE p.kind IN ('grant','checkpoint') AND a.completed AND a.s3_reconciled AND a.recipient_epoch IS NOT NULL ORDER BY p.snapshot_id,p.kind,p.pin_id LIMIT 64)", &[]).await?;
	let lost=tx.execute("UPDATE hydra.snapshot_manifest SET lifecycle='failed',safe_error='SNAPSHOT_EXPORT_MVCC_LOST',lease_until=NULL,lease_token=lease_token+1 WHERE id IN (SELECT id FROM hydra.snapshot_manifest WHERE direction='export' AND lifecycle='building' AND lease_until<=clock_timestamp() ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED)", &[]).await?;
	let abandoned_bases=tx.execute("DELETE FROM hydra.snapshot_pin WHERE ctid IN (SELECT p.ctid FROM hydra.snapshot_pin p JOIN hydra.snapshot_manifest m ON m.id=p.pin_id WHERE p.kind='export_base' AND m.direction='export' AND m.lifecycle='failed' ORDER BY p.pin_id,p.snapshot_id LIMIT 64)", &[]).await?;
	let retired = retire(&tx).await?;
	let row=tx.query_opt("SELECT m.id,m.lifecycle FROM hydra.snapshot_manifest m WHERE m.direction='export' AND ((m.lifecycle='failed' AND (m.retained_bytes>0 OR EXISTS(SELECT 1 FROM hydra.snapshot_staging_record r WHERE r.snapshot_id=m.id) OR EXISTS(SELECT 1 FROM hydra.snapshot_chunk c WHERE c.snapshot_id=m.id))) OR (m.lifecycle='complete' AND EXISTS(SELECT 1 FROM hydra.snapshot_staging_record r WHERE r.snapshot_id=m.id))) ORDER BY m.created_at,m.id LIMIT 1 FOR UPDATE OF m SKIP LOCKED", &[]).await?;
	let Some(row) = row else {
		tx.commit().await?;
		return Ok(lost > 0 || retired || released > 0 || abandoned_bases > 0);
	};
	let id: Uuid = row.get(0);
	let removed:i64=tx.query_one("WITH removed AS (DELETE FROM hydra.snapshot_staging_record WHERE ctid IN (SELECT ctid FROM hydra.snapshot_staging_record WHERE snapshot_id=$1 LIMIT 1000) RETURNING octet_length(header)+octet_length(payload) AS bytes) SELECT COALESCE(sum(bytes),0)::bigint FROM removed", &[&id]).await?.get(0);
	tx.execute(
		"UPDATE hydra.snapshot_manifest SET retained_bytes=retained_bytes-$2 WHERE id=$1",
		&[&id, &removed],
	)
	.await?;
	if row.get::<_, String>(1) == "failed" {
		tx.execute("DELETE FROM hydra.snapshot_pin WHERE kind='export_base' AND pin_id=$1", &[&id])
			.await?;
		tx.execute(
			"DELETE FROM hydra.snapshot_chunk WHERE snapshot_id=$1 AND number IN (SELECT number FROM hydra.snapshot_chunk WHERE snapshot_id=$1 ORDER BY number LIMIT 4)",
			&[&id],
		)
		.await?;
		tx.execute("UPDATE hydra.snapshot_manifest SET retained_bytes=0 WHERE id=$1 AND NOT EXISTS(SELECT 1 FROM hydra.snapshot_chunk WHERE snapshot_id=$1) AND NOT EXISTS(SELECT 1 FROM hydra.snapshot_staging_record WHERE snapshot_id=$1)", &[&id]).await?;
	}
	tx.commit().await?;
	Ok(true)
}

/// An export is reclaimable only after a newer complete semantic base has
/// subsumed it. Imports additionally require a completed reconciled rejoin and
/// no pending semantic facts; lease expiry alone never abandons an import.
async fn retire(tx: &tokio_postgres::Transaction<'_>) -> Result<bool> {
	let row=tx.query_opt(r#"SELECT m.id,m.lifecycle FROM hydra.snapshot_manifest m
 WHERE (m.direction='export' OR m.direction='import'
  AND EXISTS(SELECT 1 FROM hydra.recovery_operation o WHERE o.id=m.recovery_operation_id AND o.kind='rejoin_snapshot' AND o.phase='complete' AND o.progress->>'importId'=m.id::text AND o.progress->>'s3Reconciled'='true' AND o.progress->>'checkpointAcked'='true')
  AND NOT EXISTS(SELECT 1 FROM hydra.snapshot_projection_record r WHERE r.snapshot_id=m.id AND r.state<>'applied'))
 AND (m.lifecycle='complete' OR m.lifecycle='retired' AND (m.retained_bytes>0 OR EXISTS(SELECT 1 FROM hydra.snapshot_record_index i WHERE i.snapshot_id=m.id)))
 AND NOT EXISTS(SELECT 1 FROM hydra.snapshot_pin p WHERE p.snapshot_id=m.id)
 AND EXISTS(SELECT 1 FROM hydra.snapshot_manifest n JOIN hydra.snapshot_pin p ON p.snapshot_id=n.id AND p.kind='semantic_base' WHERE n.lifecycle='complete' AND n.created_at>m.created_at)
 AND NOT EXISTS(SELECT 1 FROM hydra.recovery_operation o WHERE o.phase NOT IN ('complete','failed') AND (o.progress->>'snapshotId'=m.id::text OR o.progress->>'importId'=m.id::text OR o.progress->>'donorSnapshot'=m.id::text))
 ORDER BY m.created_at,m.id LIMIT 1 FOR UPDATE OF m SKIP LOCKED"#,&[]).await?;
	let Some(row) = row else {
		return Ok(false);
	};
	let id: Uuid = row.get(0);
	tx.execute(
		"UPDATE hydra.snapshot_manifest SET lifecycle='retired' WHERE id=$1 AND lifecycle='complete'",
		&[&id],
	)
	.await?;
	let removed:i64=tx.query_one("WITH removed AS (DELETE FROM hydra.snapshot_chunk WHERE snapshot_id=$1 AND number IN (SELECT number FROM hydra.snapshot_chunk WHERE snapshot_id=$1 ORDER BY number LIMIT 4) RETURNING octet_length(canonical_bytes) AS bytes) SELECT COALESCE(sum(bytes),0)::bigint FROM removed", &[&id]).await?.get(0);
	let staged:i64=tx.query_one("WITH removed AS (DELETE FROM hydra.snapshot_staging_record WHERE ctid IN (SELECT ctid FROM hydra.snapshot_staging_record WHERE snapshot_id=$1 LIMIT 1000) RETURNING octet_length(header)+octet_length(payload) AS bytes) SELECT COALESCE(sum(bytes),0)::bigint FROM removed", &[&id]).await?.get(0);
	let removed = removed + staged;
	tx.execute(
		"DELETE FROM hydra.snapshot_record_index WHERE ctid IN (SELECT ctid FROM hydra.snapshot_record_index WHERE snapshot_id=$1 LIMIT 1000)",
		&[&id],
	)
	.await?;
	tx.execute(
		"UPDATE hydra.snapshot_manifest m SET retained_bytes=CASE WHEN NOT EXISTS(SELECT 1 FROM hydra.snapshot_chunk WHERE snapshot_id=m.id) AND NOT EXISTS(SELECT 1 FROM hydra.snapshot_record_index WHERE snapshot_id=m.id) AND NOT EXISTS(SELECT 1 FROM hydra.snapshot_staging_record WHERE snapshot_id=m.id) THEN 0 ELSE retained_bytes-$2 END WHERE id=$1",
		&[&id, &removed],
	)
	.await?;
	Ok(true)
}
