use super::operations::{self, Enqueue};
use crate::{
	runtime::config::ValidatedConfig,
	state::{Result, StateError, database::Pool},
};
use serde_json::json;
use uuid::Uuid;
pub async fn begin(config: &ValidatedConfig, pool: &Pool, donor: Uuid) -> Result<Uuid> {
	let cfg = &config.config;
	if !cfg.replication.enabled
		|| donor.is_nil()
		|| donor == cfg.site_id
		|| cfg.database.history_lost
		|| cfg.database.recovery_epoch != 0
		|| !cfg.replication.peer.sites.iter().any(|p| p.id == donor)
	{
		return Err(StateError::Peer("PEER_JOIN_CONFIGURATION"));
	}
	let mut c = pool.get().await?;
	let generation = c.projection_generation().ok_or(StateError::Configuration)?;
	let tx = c.transaction().await?;
	tx.query_one("SELECT hydra.management_guard()", &[]).await?;
	if let Some(r) = tx
		.query_opt(
			"SELECT installation_id,site_id,donor_site,operation_id FROM hydra.peer_join_state FOR UPDATE",
			&[],
		)
		.await?
	{
		if r.get::<_, Uuid>(0) == cfg.installation_id && r.get::<_, Uuid>(1) == cfg.site_id && r.get::<_, Uuid>(2) == donor {
			return Ok(r.get(3));
		}
		return Err(StateError::Conflict);
	}
	let populated:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM ui_user) OR EXISTS(SELECT 1 FROM virtual_bucket) OR EXISTS(SELECT 1 FROM source_connection) OR EXISTS(SELECT 1 FROM object_revision) OR EXISTS(SELECT 1 FROM s3_principal) OR EXISTS(SELECT 1 FROM outbox_event) OR EXISTS(SELECT 1 FROM hydra.instance_runtime WHERE heartbeat_until>clock_timestamp()) OR NOT hydra.native_work_enabled()",&[]).await?.get(0);
	if populated {
		return Err(StateError::Peer("PEER_JOIN_EMPTY_DATABASE_REQUIRED"));
	}
	tx.execute(
		"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='FRESH_JOIN_REQUIRED',gate_revision=gate_revision+1 WHERE remote_site_id=$1",
		&[&donor],
	)
	.await?;
	let operation = Uuid::new_v4();
	operations::enqueue_in(
		&tx,
		&Enqueue {
			id: operation,
			local: cfg.site_id,
			remote: Some(donor),
			kind: "rejoin_snapshot".into(),
			expected_generation: generation,
			decision_generation: 1,
			body: json!({"reason":"explicit local fresh peer join","freshJoin":true}),
		},
	)
	.await?;
	tx.execute(
		"INSERT INTO hydra.peer_join_state(installation_id,site_id,donor_site,operation_id) VALUES($1,$2,$3,$4)",
		&[&cfg.installation_id, &cfg.site_id, &donor, &operation],
	)
	.await?;
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result) VALUES(gen_random_uuid(),'site',$1,'recovery.fresh_peer_join',$2,'success')",
		&[&cfg.site_id, &vec![operation, donor]],
	)
	.await?;
	crate::state::commit(tx).await?;
	Ok(operation)
}
