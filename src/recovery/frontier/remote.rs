use crate::{
	replication::CheckpointFrontier,
	state::{Result, StateError},
};
use tokio_postgres::{GenericClient, Transaction};
use uuid::Uuid;

pub(crate) struct Proof {
	grant: Uuid,
	pub checkpoint: CheckpointFrontier,
}

pub(crate) async fn verify<C: GenericClient + Sync>(db: &C, remote: Uuid, epoch: Uuid, cp: &CheckpointFrontier) -> Result<Proof> {
	let numbers = [
		cp.projection_generation,
		cp.snapshot_received_through,
		cp.snapshot_applied_through,
		cp.segment_received_through,
		cp.segment_applied_through,
	];
	if cp.projection_generation == 0
		|| numbers.iter().any(|n| *n > i64::MAX as u64)
		|| cp.manifest_sha256.len() != 32
		|| cp.snapshot_applied_through > cp.snapshot_received_through
		|| cp.snapshot_received_through > cp.segment_received_through
		|| cp.segment_applied_through > cp.segment_received_through
		|| cp.snapshot_applied_through > cp.segment_applied_through
	{
		return Err(StateError::Peer("REMOTE_CHECKPOINT_BOUNDS"));
	}
	let row=db.query_opt("SELECT g.id,m.barrier,s.last_sequence,a.recipient_generation,a.manifest_hash,a.snapshot_received_through,a.snapshot_applied_through,a.segment_received_through,a.segment_applied_through FROM hydra.snapshot_grant g JOIN hydra.snapshot_manifest m ON m.id=g.snapshot_id JOIN publication_state s ON s.epoch=m.epoch LEFT JOIN hydra.snapshot_checkpoint_ack a ON a.grant_id=g.id WHERE g.recipient_site=$1 AND g.manifest_hash=$2 AND m.epoch=$3 AND m.direction='export' AND (m.lifecycle='complete' OR m.lifecycle='retired' AND a.completed AND a.s3_reconciled) AND (NOT g.revoked OR a.completed) ORDER BY a.completed DESC NULLS LAST,g.decision_generation DESC,g.id LIMIT 1", &[&remote,&cp.manifest_sha256,&epoch]).await?.ok_or(StateError::Peer("REMOTE_CHECKPOINT_UNKNOWN"))?;
	if row.get::<_, i64>(1) as u64 != cp.snapshot_received_through || cp.segment_received_through > row.get::<_, i64>(2) as u64 {
		return Err(StateError::Peer("REMOTE_CHECKPOINT_BOUNDS"));
	}
	if let Some(generation) = row.get::<_, Option<i64>>(3) {
		if generation as u64 != cp.projection_generation || row.get::<_, Option<Vec<u8>>>(4).as_deref() != Some(cp.manifest_sha256.as_slice()) {
			return Err(StateError::Peer("REMOTE_CHECKPOINT_IDENTITY"));
		}
		let old_snapshot = row.get::<_, Option<i64>>(5).unwrap_or(0) as u64;
		if old_snapshot != 0 && old_snapshot != cp.snapshot_received_through
			|| row.get::<_, Option<i64>>(6).unwrap_or(0) as u64 > cp.snapshot_applied_through
			|| row.get::<_, Option<i64>>(7).unwrap_or(0) as u64 > cp.segment_received_through
			|| row.get::<_, Option<i64>>(8).unwrap_or(0) as u64 > cp.segment_applied_through
		{
			return Err(StateError::Peer("REMOTE_CHECKPOINT_ROLLBACK"));
		}
	}
	Ok(Proof {
		grant: row.get(0),
		checkpoint: cp.clone(),
	})
}

pub(crate) async fn save(tx: &Transaction<'_>, proof: &Proof) -> Result<()> {
	let cp = &proof.checkpoint;
	let n=tx.execute("INSERT INTO hydra.snapshot_checkpoint_ack(grant_id,recipient_generation,manifest_hash,s3_reconciled,completed,snapshot_received_through,snapshot_applied_through,segment_received_through,segment_applied_through) VALUES($1,$2,$3,false,false,$4,$5,$6,$7) ON CONFLICT(grant_id) DO UPDATE SET snapshot_received_through=excluded.snapshot_received_through,snapshot_applied_through=GREATEST(snapshot_checkpoint_ack.snapshot_applied_through,excluded.snapshot_applied_through),segment_received_through=GREATEST(snapshot_checkpoint_ack.segment_received_through,excluded.segment_received_through),segment_applied_through=GREATEST(snapshot_checkpoint_ack.segment_applied_through,excluded.segment_applied_through) WHERE snapshot_checkpoint_ack.recipient_generation=excluded.recipient_generation AND snapshot_checkpoint_ack.manifest_hash=excluded.manifest_hash", &[&proof.grant,&(cp.projection_generation as i64),&cp.manifest_sha256,&(cp.snapshot_received_through as i64),&(cp.snapshot_applied_through as i64),&(cp.segment_received_through as i64),&(cp.segment_applied_through as i64)]).await?;
	if n != 1 {
		return Err(StateError::Peer("REMOTE_CHECKPOINT_IDENTITY"));
	}
	Ok(())
}
