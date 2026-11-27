use super::{ApiError, Management, Result};
use uuid::Uuid;

tokio::task_local! {
	pub(super) static REQUEST_ID: Uuid;
}

pub(super) fn request_id() -> Option<Uuid> {
	REQUEST_ID.try_with(|id| *id).ok()
}

pub(super) async fn guard(tx: &tokio_postgres::Transaction<'_>) -> Result<()> {
	tx.query_one(
		"SELECT hydra.management_guard(),set_config('hydra.management_request_id',$1,true)",
		&[&request_id().map_or_else(String::new, |id| id.to_string())],
	)
	.await?;
	Ok(())
}

pub(super) async fn tag(tx: &tokio_postgres::Transaction<'_>) -> Result<()> {
	tx.query_one(
		"SELECT set_config('hydra.management_request_id',$1,true)",
		&[&request_id().map_or_else(String::new, |id| id.to_string())],
	)
	.await?;
	Ok(())
}

pub(super) async fn denied(state: &Management, actor: Uuid, action: &str, error: &ApiError) -> Result<()> {
	// Keep request and provider text out of the audit record.
	let reason = match error.code {
		"Forbidden" => "role_required",
		"ResourceBusy" => "resource_busy",
		"KeyInactive" => "key_inactive",
		"LastAdministratorRequired" => "last_administrator",
		"SourceCapabilityConflict" => "capability_conflict",
		"RejoinUnavailable" | "RecoveryUnavailable" | "PeerNotConfigured" => "rejoin_unavailable",
		"PrimaryRequired" | "PrimarySourceRequired" | "LastVerifiedReplica" => "replica_required",
		_ => return Ok(()),
	};
	let mut client = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
	let tx = client.transaction().await?;
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result,reason,request_id)
		 VALUES($1,'ui_user',$2,$3,'{}','denied',$4,$5)",
		&[&Uuid::new_v4(), &actor, &action, &reason, &request_id()],
	)
	.await?;
	crate::state::commit(tx).await?;
	Ok(())
}
