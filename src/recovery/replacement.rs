use super::{
	operations::{self, Lease},
	worker::Worker,
};
use crate::state::{Result, StateError};
use serde_json::json;
use uuid::Uuid;
pub(super) async fn step(worker: &Worker, lease: &Lease) -> Result<()> {
	let pool = &worker.management.recovery_pool;
	let mut c = pool.get().await?;
	let tx = c.transaction().await?;
	tx.query_one("SELECT hydra.management_guard()", &[]).await?;
	if tx
		.query_opt(
			"SELECT id FROM hydra.recovery_operation WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() FOR UPDATE",
			&[&lease.id, &lease.worker, &lease.token],
		)
		.await?
		.is_none()
	{
		return Err(StateError::StaleLease);
	}
	let proof=tx.query_opt("SELECT g.id,GREATEST(m.barrier,a.segment_applied_through) FROM hydra.site_replacement r JOIN hydra.snapshot_grant g ON g.recipient_site=r.replacement_site AND g.source_site=r.donor_site JOIN hydra.snapshot_manifest m ON m.id=g.snapshot_id AND m.epoch=r.donor_epoch JOIN hydra.snapshot_checkpoint_ack a ON a.grant_id=g.id LEFT JOIN peer_state p ON p.remote_site_id=r.replacement_site WHERE r.operation_id=$1 AND a.completed AND a.s3_reconciled AND NOT g.revoked AND a.recipient_epoch IS NOT NULL AND (p.remote_epoch IS NULL OR p.remote_epoch=a.recipient_epoch) AND m.barrier>=r.required_through AND a.manifest_hash=g.manifest_hash AND m.lifecycle IN ('complete','retired') ORDER BY GREATEST(m.barrier,a.segment_applied_through) DESC LIMIT 1", &[&lease.id]).await?;
	if let Some(row) = proof {
		let grant: Uuid = row.get(0);
		let through: i64 = row.get(1);
		tx.execute(
			"UPDATE hydra.site_replacement SET checkpoint_grant=$2,covered_through=$3,verified_at=clock_timestamp() WHERE operation_id=$1",
			&[&lease.id, &grant, &through],
		)
		.await?;
		let n=tx.execute("UPDATE hydra.recovery_operation SET phase='complete',progress=$4,safe_error=NULL,lease_until=NULL,revision=gen_random_uuid(),updated_at=clock_timestamp() WHERE id=$1 AND owner_instance=$2 AND lease_token=$3", &[&lease.id,&lease.worker,&lease.token,&json!({"stage":"complete","checkpointGrantId":grant,"coveredThrough":through.to_string()})]).await?;
		if n != 1 {
			return Err(StateError::StaleLease);
		}
		crate::state::commit(tx).await
	} else {
		tx.commit().await?;
		drop(c);
		operations::defer(pool, lease, "REPLACEMENT_AWAITING_CHECKPOINT", std::time::Duration::from_secs(30)).await
	}
}
