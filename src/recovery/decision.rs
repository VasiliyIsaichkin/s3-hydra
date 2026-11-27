use crate::state::{Result, StateError};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(super) async fn capture(tx: &Transaction<'_>, operation: Uuid, remote: Uuid) -> Result<()> {
	let row = tx
		.query_opt(
			"SELECT remote_epoch,gate_revision FROM peer_state WHERE remote_site_id=$1 FOR SHARE",
			&[&remote],
		)
		.await?
		.ok_or(StateError::Peer("RECOVERY_PEER_UNKNOWN"))?;
	tx.execute(
		"INSERT INTO hydra.recovery_decision_scope(operation_id,remote_site,remote_epoch,gate_revision) VALUES($1,$2,$3,$4)",
		&[&operation, &remote, &row.get::<_, Option<Uuid>>(0), &row.get::<_, i64>(1)],
	)
	.await?;
	Ok(())
}

/// A successful older checkpoint is not authority to erase a newer integrity gate.
pub(super) async fn check(tx: &Transaction<'_>, operation: Uuid, remote: Uuid) -> Result<()> {
	// Callers hold the shared switch lock. A candidate has its own search_path,
	// but authorization belongs to the currently active bank, including new gates.
	let slot: i16 = tx
		.query_one(
			"SELECT g.slot FROM hydra.projection_state s JOIN hydra.projection_generation g ON g.generation=s.active_generation WHERE s.singleton",
			&[],
		)
		.await?
		.get(0);
	let table = match slot {
		1 => "hydra_projection_1.peer_state",
		2 => "hydra_projection_2.peer_state",
		_ => return Err(StateError::Configuration),
	};
	let sql = format!(
		"SELECT d.operation_id FROM hydra.recovery_decision_scope d JOIN {table} p ON p.remote_site_id=d.remote_site JOIN hydra.site s ON s.id=p.remote_site_id WHERE d.operation_id=$1 AND d.remote_site=$2 AND d.gate_revision=p.gate_revision AND (d.remote_epoch IS NULL OR d.remote_epoch=p.remote_epoch) AND NOT s.deleted FOR UPDATE OF p FOR SHARE OF s,d"
	);
	let valid = tx.query_opt(&sql, &[&operation, &remote]).await?.is_some();
	if valid { Ok(()) } else { Err(StateError::Peer("RECOVERY_DECISION_STALE")) }
}
