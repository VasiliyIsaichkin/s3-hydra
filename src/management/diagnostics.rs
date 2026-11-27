use super::{ApiError, Management, Result, auth, resources, validation as v};
use axum::{http::HeaderMap, response::Response};
use serde_json::Value;
use std::sync::Arc;
use uuid::Uuid;
pub async fn start(state: Arc<Management>, headers: &HeaderMap, source: Uuid, body: Value) -> Result<Response> {
	v::fields(&body, &[], &[])?;
	let idem = headers
		.get("idempotency-key")
		.and_then(|h| h.to_str().ok())
		.and_then(|s| Uuid::parse_str(s).ok())
		.ok_or(ApiError::invalid())?;
	let mut c = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
	let tx = c.transaction().await?;
	super::audit::guard(&tx).await?;
	let user = auth::session(&*tx, headers).await?;
	if !user.full {
		return Err(ApiError::new(403, "Forbidden"));
	}
	auth::origin(&state, headers)?;
	auth::check_csrf(&user, headers)?;
	let scope = format!("POST /api/v1/sources/{source}/diagnostics");
	super::idempotency::expire(&tx, user.user, &scope, idem).await?;
	let canonical =
		serde_json::to_vec(&(state.installation, &scope, headers.get("if-match").and_then(|h| h.to_str().ok()))).map_err(|_| ApiError::invalid())?;
	if let Some(r) = tx
		.query_opt(
			"SELECT request_hash,digest_key_id,response FROM management_idempotency WHERE actor_id=$1 AND endpoint_scope=$2 AND idempotency_key=$3",
			&[&user.user, &scope, &idem.to_string()],
		)
		.await?
	{
		if r.get::<_, Vec<u8>>(0) != state.keyring.request_digest(r.get(1), &canonical)? {
			return Err(ApiError::new(409, "IdempotencyConflict"));
		}
		return auth::accepted(r.get(2));
	}
	if !tx.query_one("SELECT hydra.native_work_enabled()", &[]).await?.get::<_, bool>(0) {
		return Err(ApiError::new(409, "S3ReconstructionInert"));
	}
	tx.query_opt("SELECT id FROM source_connection WHERE id=$1 AND NOT deleted FOR UPDATE", &[&source])
		.await?
		.ok_or(ApiError::new(404, "NotFound"))?;
	let old = resources::get(&*tx, "sources", source).await?;
	v::etag(headers, &old["revision"])?;
	if tx.query_one("SELECT EXISTS(SELECT 1 FROM probe_run WHERE source_id=$1 AND cleanup_status<>'clean') OR EXISTS(SELECT 1 FROM source_operation WHERE source_id=$1 AND kind='source_diagnostics' AND state='running')",&[&source]).await?.get::<_,bool>(0){return Err(ApiError::new(409,"ResourceBusy"));}
	let id = Uuid::new_v4();
	tx.execute(
		"INSERT INTO source_operation(id,source_id,kind,state) VALUES($1,$2,'source_diagnostics','running')",
		&[&id, &source],
	)
	.await?;
	let result = super::sources::operation(&*tx, id).await?;
	let hash = state.keyring.request_digest(state.keyring.active, &canonical)?;
	tx.execute("INSERT INTO management_idempotency(actor_id,endpoint_scope,idempotency_key,request_hash,result_ref,expires_at,digest_key_id,response,response_status) VALUES($1,$2,$3,$4,$5,now()+interval '24 hours',$6,$7,202)",&[&user.user,&scope,&idem.to_string(),&hash,&id,&state.keyring.active,&result]).await?;
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result,operation_id) VALUES($1,'ui_user',$2,'source_diagnostics',$3,'accepted',$4)",
		&[&Uuid::new_v4(), &user.user, &vec![source], &id],
	)
	.await?;
	crate::state::commit(tx).await?;
	drop(c);
	tokio::spawn(async move {
		execute(state, source, id).await;
	});
	auth::accepted(result)
}
pub async fn execute(state: Arc<Management>, source: Uuid, id: Uuid) {
	if crate::sources::recovery::operation(&state, source, id).await.is_err() {
		eprintln!("source_diagnostic_recovery_pending");
	}
}
