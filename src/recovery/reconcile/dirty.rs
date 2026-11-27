use crate::{
	recovery::{operations::Lease, worker::Worker},
	state::{Result, StateError},
};
use serde_json::{Value, json};
use uuid::Uuid;

/// Account known local changes against durable replica/repair facts, not another
/// namespace walk. This proof does not claim that pending replicas are synchronized.
pub(super) async fn step(worker: &Worker, lease: &Lease, generation: i64) -> Result<Option<Value>> {
	let pool = &worker.management.recovery_pool;
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	let cutoff = lease
		.progress
		.get("dirtyCutoff")
		.and_then(Value::as_str)
		.map(|s| s.parse::<i64>())
		.transpose()
		.map_err(|_| StateError::Configuration)?;
	if cutoff.is_none() {
		// Existing writers already hold this switch lock shared. The exclusive
		// PG-only cutoff waits for their commits; no network call holds it.
		tx.query_one("SELECT pg_advisory_xact_lock(3829910790)", &[]).await?;
		let row=tx.query_opt("SELECT progress FROM hydra.recovery_operation WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND phase='reconcile' FOR UPDATE", &[&lease.id,&lease.worker,&lease.token]).await?.ok_or(StateError::StaleLease)?;
		let mut progress: Value = row.get(0);
		let cutoff: i64 = tx
			.query_one(
				"SELECT COALESCE(max(change_order),0)::bigint FROM hydra.recovery_key_delta WHERE operation_id=$1",
				&[&lease.id],
			)
			.await?
			.get(0);
		progress["dirtyCutoff"] = json!(cutoff.to_string());
		tx.execute(
			"UPDATE hydra.recovery_operation SET progress=$2,revision=gen_random_uuid(),updated_at=clock_timestamp() WHERE id=$1",
			&[&lease.id, &progress],
		)
		.await?;
		tx.commit().await?;
		return Ok(None);
	}
	let cutoff = cutoff.ok_or(StateError::Configuration)?;
	if cutoff < 0 {
		return Err(StateError::Configuration);
	}
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	let rows=tx.query("SELECT bucket_id,key_bytes,change_order FROM hydra.recovery_key_delta WHERE operation_id=$1 AND generation=$2 AND change_order<=$3 AND NOT accounted ORDER BY change_order LIMIT 32 FOR UPDATE SKIP LOCKED", &[&lease.id,&generation,&cutoff]).await?;
	let had_rows = !rows.is_empty();
	for row in rows {
		let bucket: Uuid = row.get(0);
		let key: Vec<u8> = row.get(1);
		let head=tx.query_opt("SELECT h.head_revision_id,h.state,NOT EXISTS(SELECT 1 FROM bucket_source b WHERE b.bucket_id=h.bucket_id AND b.desired_enabled AND NOT EXISTS(SELECT 1 FROM replica_state p WHERE p.revision_id=h.head_revision_id AND p.source_id=b.source_id AND p.state='verified') AND NOT EXISTS(SELECT 1 FROM repair_job j WHERE j.revision_id=h.head_revision_id AND j.destination_source_id=b.source_id AND j.state<>'complete')) FROM object_head h WHERE h.bucket_id=$1 AND h.key_bytes=$2 FOR SHARE OF h", &[&bucket,&key]).await?.ok_or(StateError::Peer("RECOVERY_DIRTY_KEY_UNRESOLVED"))?;
		let state: String = head.get(1);
		if state != "payload_lost" && !head.get::<_, bool>(2) {
			return Err(StateError::Peer("RECOVERY_DIRTY_KEY_UNRESOLVED"));
		}
		let revision: Option<Uuid> = head.get(0);
		let reason = if state == "payload_lost" {
			"payload_lost"
		} else {
			"replica_or_durable_obligation"
		};
		tx.execute(
			"UPDATE hydra.recovery_key_delta SET accounted=true,accounted_revision=$4,accounted_reason=$5 WHERE operation_id=$1 AND bucket_id=$2 AND key_bytes=$3",
			&[&lease.id, &bucket, &key, &revision, &reason],
		)
		.await?;
	}
	let pending: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.recovery_key_delta WHERE operation_id=$1 AND generation=$2 AND change_order<=$3 AND NOT accounted)",
			&[&lease.id, &generation, &cutoff],
		)
		.await?
		.get(0);
	tx.commit().await?;
	if had_rows || pending { Ok(None) } else { Ok(Some(lease.progress.clone())) }
}
