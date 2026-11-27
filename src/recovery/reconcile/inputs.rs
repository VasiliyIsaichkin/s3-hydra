use crate::{recovery::operations::Lease, state::Result};
use uuid::Uuid;

/// Invalidate a completed proof when its inputs change. Only one binding is
/// restarted per short transaction; other checkpoints and native obligations survive.
pub(super) async fn refresh(tx: &tokio_postgres::Transaction<'_>, lease: &Lease) -> Result<()> {
	let row=tx.query_opt("SELECT r.binding_id,r.bucket_id FROM hydra.recovery_binding_scan r JOIN bucket_source b ON b.id=r.binding_id JOIN source_connection s ON s.id=r.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE r.operation_id=$1 AND (r.config_generation,r.credential_generation,r.mode_epoch) IS DISTINCT FROM (s.config_generation,c.generation,b.mode_epoch) ORDER BY r.binding_id LIMIT 1", &[&lease.id]).await?;
	let Some(row) = row else { return Ok(()) };
	let binding: Uuid = row.get(0);
	let bucket: Uuid = row.get(1);
	tx.query_one("SELECT id FROM virtual_bucket WHERE id=$1 FOR SHARE", &[&bucket]).await?;
	let current=tx.query_opt("SELECT s.config_generation,c.generation,b.mode_epoch,r.child_operation FROM observation_checkpoint o JOIN bucket_source b ON b.id=o.binding_id JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id JOIN hydra.recovery_binding_scan r ON r.binding_id=b.id AND r.operation_id=$2 WHERE b.id=$1 AND (o.lease_until IS NULL OR o.lease_until<=clock_timestamp()) AND (o.requested_operation IS NULL OR o.requested_operation=r.child_operation) FOR UPDATE OF o,r FOR SHARE OF b,s,c", &[&binding,&lease.id]).await?;
	let Some(current) = current else { return Ok(()) };
	let config: i64 = current.get(0);
	let credential: i64 = current.get(1);
	let epoch: i64 = current.get(2);
	let old: Uuid = current.get(3);
	tx.execute(
		"UPDATE hydra.recovery_operation SET progress=progress-'dirtyCutoff'-'s3Reconciled'-'reconciliationGeneration' WHERE id=$1",
		&[&lease.id],
	)
	.await?;
	tx.execute(
		"UPDATE source_operation SET state='cancelled',report='{\"reason\":\"RecoveryInputsChanged\"}' WHERE id=$1 AND state='running'",
		&[&old],
	)
	.await?;
	tx.execute("UPDATE observation_checkpoint SET requested_operation=NULL,lease_owner=NULL,lease_until=NULL,phase='idle',stage='current',cursor=NULL,version_cursor=NULL,key_cursor=NULL,candidate_cursor=NULL,candidate_mtime=NULL,mode_epoch=$2,baseline=baseline-'pendingPage' WHERE binding_id=$1", &[&binding,&epoch]).await?;
	tx.execute("UPDATE hydra.recovery_binding_scan SET child_operation=$3,state='pending',native_mode=NULL,config_generation=$4,credential_generation=$5,mode_epoch=$6,safe_error=NULL,next_attempt_at=clock_timestamp() WHERE operation_id=$1 AND binding_id=$2", &[&lease.id,&binding,&Uuid::new_v4(),&config,&credential,&epoch]).await?;
	Ok(())
}
