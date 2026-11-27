//! Explicit standalone-to-peer transition. The legacy journal is retained under
//! its original epoch; capture starts before any paged baseline work.
use super::operations::{self, Enqueue};
use crate::{
	runtime::config::ValidatedConfig,
	state::{Result, StateError, database::Pool},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use uuid::Uuid;
mod configuration;
mod worker;
pub(super) use worker::step;

pub async fn arm(validated: &ValidatedConfig, pool: &Pool) -> Result<Uuid> {
	let config = &validated.config;
	let keyring = crate::security::KeyRing::parse(validated.master_keyring.as_ref().ok_or(StateError::Configuration)?)
		.map_err(|_| StateError::Peer("PEER_BOOTSTRAP_MASTER_KEY_REQUIRED"))?;
	if !config.replication.enabled || config.replication.initial_primary_site_id != Some(config.site_id) || config.database.history_lost {
		return Err(StateError::Peer("PEER_BOOTSTRAP_CONFIGURATION"));
	}
	let peers = config.replication.peer.sites.iter().map(|p| (&p.id, &p.name, &p.endpoint)).collect::<Vec<_>>();
	let hash = Sha256::digest(
		serde_json::to_vec(&(config.installation_id, config.site_id, config.database.recovery_epoch, &peers)).map_err(|_| StateError::Configuration)?,
	)
	.to_vec();
	let mut db = pool.get().await?;
	let generation = db.projection_generation().ok_or(StateError::Configuration)?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock(3829910790)", &[]).await?;
	tx.query_one("SELECT pg_advisory_xact_lock(3829910792)", &[]).await?;
	if let Some(old) = tx
		.query_opt(
			"SELECT operation_id,config_hash,runtime_epoch FROM hydra.peer_bootstrap_state WHERE installation_id=$1 FOR UPDATE",
			&[&config.installation_id],
		)
		.await?
	{
		if old.get::<_, Vec<u8>>(1) != hash || old.get::<_, i64>(2) != config.database.recovery_epoch {
			return Err(StateError::Conflict);
		}
		return Ok(old.get(0));
	}
	let running: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.instance_runtime WHERE heartbeat_until>clock_timestamp())",
			&[],
		)
		.await?
		.get(0);
	if running {
		return Err(StateError::Peer("PEER_BOOTSTRAP_STOP_INSTANCES"));
	}
	if tx
		.query_one("SELECT EXISTS(SELECT 1 FROM peer_local_state WHERE enabled)", &[])
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Peer("PEER_BOOTSTRAP_ALREADY_ENABLED"));
	}
	let state = tx
		.query_one("SELECT epoch,recovery_required FROM hydra.database_recovery FOR UPDATE", &[])
		.await?;
	let old_runtime: i64 = state.get(0);
	if state.get::<_, bool>(1) {
		return Err(StateError::RecoveryRequired);
	}
	if old_runtime.checked_add(1) != Some(config.database.recovery_epoch) {
		return Err(StateError::Peer("PEER_BOOTSTRAP_NEXT_RUNTIME_EPOCH_REQUIRED"));
	}
	let publication = tx.query_one("SELECT epoch,last_sequence FROM publication_state FOR UPDATE", &[]).await?;
	let old_epoch: Uuid = publication.get(0);
	let new_epoch = Uuid::new_v4();
	let operation = Uuid::new_v4();
	crate::replication::bootstrap::initialize_accumulated(&tx, config).await?;
	tx.execute(
		"UPDATE hydra.database_recovery SET epoch=$1,declared_at=clock_timestamp() WHERE singleton",
		&[&config.database.recovery_epoch],
	)
	.await?;
	tx.execute("UPDATE publication_state SET epoch=$1,last_sequence=0 WHERE singleton", &[&new_epoch])
		.await?;
	configuration::seed(&tx, &keyring, config.installation_id).await?;
	tx.execute("UPDATE peer_local_state SET control_baseline_initialized=true", &[]).await?;
	tx.execute(
		"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='BOOTSTRAP_REQUIRED',gate_revision=gate_revision+1",
		&[],
	)
	.await?;
	operations::enqueue_in(
		&tx,
		&Enqueue {
			id: operation,
			local: config.site_id,
			remote: None,
			kind: "bootstrap".into(),
			expected_generation: generation,
			decision_generation: 1,
			body: json!({"source":"explicit_local_operator","configHash":hash}),
		},
	)
	.await?;
	tx.execute("INSERT INTO hydra.peer_bootstrap_state(installation_id,operation_id,config_hash,old_epoch,new_epoch,runtime_epoch,phase) VALUES($1,$2,$3,$4,$5,$6,'capture_enabled')", &[&config.installation_id,&operation,&hash,&old_epoch,&new_epoch,&config.database.recovery_epoch]).await?;
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result) VALUES($1,'system',$2,'recovery.peer_bootstrap_arm',$3,'success')",
		&[&Uuid::new_v4(), &config.site_id, &vec![operation]],
	)
	.await?;
	crate::state::commit(tx).await?;
	Ok(operation)
}
