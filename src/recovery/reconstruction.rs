//! Fresh-installation reconstruction. No old logical identity is inferred from S3.
use crate::{
	runtime::config::ValidatedConfig,
	state::{Result, StateError, database::Pool},
};
mod apply;
mod baseline;
mod catalog;
mod choices;
mod listing;
mod preview;
mod verification;
pub(super) use apply::step as apply_step;
pub(crate) fn validate_preview(body: &serde_json::Value) -> Result<()> {
	let r: preview::Request = serde_json::from_value(body.clone()).map_err(|_| StateError::Configuration)?;
	if r.reason.is_empty() || r.reason.len() > 1024 || r.buckets.is_empty() || r.buckets.len() > 64 {
		return Err(StateError::Configuration);
	}
	let mut buckets = std::collections::HashSet::new();
	let mut sources = std::collections::HashSet::new();
	for b in r.buckets {
		if b.bucket_id.is_nil()
			|| !buckets.insert(b.bucket_id)
			|| !matches!(b.policy.as_str(), "source_priority" | "native_last_modified" | "manual")
			|| b.source_order.is_empty()
			|| b.source_order.len() > 32
			|| b.source_order.iter().any(|id| id.is_nil() || !sources.insert(*id))
		{
			return Err(StateError::Configuration);
		}
	}
	Ok(())
}
pub(super) use preview::step;

pub async fn arm(config: &ValidatedConfig, pool: &Pool) -> Result<()> {
	if config.config.database.history_lost || config.config.database.recovery_epoch != 0 {
		return Err(StateError::Peer("S3_RECONSTRUCTION_FRESH_INSTALLATION_REQUIRED"));
	}
	let mut c = pool.get().await?;
	let tx = c.transaction().await?;
	tx.query_one("SELECT hydra.management_guard()", &[]).await?;
	if let Some(old) = tx
		.query_opt("SELECT installation_id,site_id,state FROM hydra.s3_reconstruction FOR UPDATE", &[])
		.await?
	{
		if old.get::<_, uuid::Uuid>(0) == config.config.installation_id
			&& old.get::<_, uuid::Uuid>(1) == config.config.site_id
			&& old.get::<_, String>(2) == "inert"
		{
			return Ok(());
		}
		return Err(StateError::Conflict);
	}
	let invalid: bool = tx.query_one("SELECT EXISTS(SELECT 1 FROM hydra.instance_runtime WHERE heartbeat_until>clock_timestamp()) OR EXISTS(SELECT 1 FROM object_revision) OR EXISTS(SELECT 1 FROM mutation_attempt) OR EXISTS(SELECT 1 FROM multipart_upload) OR EXISTS(SELECT 1 FROM probe_run) OR EXISTS(SELECT 1 FROM hydra.peer_snapshot_frontier) OR EXISTS(SELECT 1 FROM hydra.database_recovery WHERE epoch<>0 OR recovery_required)", &[]).await?.get(0);
	if invalid {
		return Err(StateError::Peer("S3_RECONSTRUCTION_FRESH_INSTALLATION_REQUIRED"));
	}
	tx.execute(
		"INSERT INTO hydra.s3_reconstruction(installation_id,site_id,state) VALUES($1,$2,'inert')",
		&[&config.config.installation_id, &config.config.site_id],
	)
	.await?;
	tx.execute("INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result) VALUES(gen_random_uuid(),'system',$1,'recovery.s3_reconstruction_arm','{}','success')", &[&config.config.site_id]).await?;
	crate::state::commit(tx).await
}
