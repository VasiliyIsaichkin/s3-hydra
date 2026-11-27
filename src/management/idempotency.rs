use super::{ApiError, Result, validation};
use axum::http::HeaderMap;
use serde_json::Value;
use uuid::Uuid;

/// Preserve the existing digest format to allow exact replay of old receipts.
/// The ledger is local to the site, including on intact-PG rejoin.
pub(super) fn canonical(installation: Uuid, scope: &str, headers: &HeaderMap, body: &Value) -> Result<Vec<u8>> {
	serde_json::to_vec(&(installation, scope, headers.get("if-match").and_then(|s| s.to_str().ok()), body)).map_err(|_| super::ApiError::invalid())
}

pub(super) async fn expire(tx: &tokio_postgres::Transaction<'_>, actor: Uuid, scope: &str, key: Uuid) -> Result<()> {
	tx.execute(
		"DELETE FROM management_idempotency i
		  WHERE actor_id=$1 AND endpoint_scope=$2 AND idempotency_key=$3 AND
		  ((operation_id IS NULL AND response_status IS DISTINCT FROM 202 AND expires_at<=clock_timestamp())
		   OR EXISTS(SELECT 1 FROM hydra.management_command_outcome o WHERE o.operation_id=i.operation_id
		     AND o.completed_at+interval '24 hours'<=clock_timestamp()))",
		&[&actor, &scope, &key.to_string()],
	)
	.await?;
	Ok(())
}

pub(super) fn key(headers: &HeaderMap) -> Result<Uuid> {
	let invalid = ApiError::new(400, "IdempotencyKeyRequired");
	if headers.get_all("idempotency-key").iter().count() != 1 {
		return Err(invalid);
	}
	headers
		.get("idempotency-key")
		.and_then(|h| h.to_str().ok())
		.and_then(|s| Uuid::parse_str(s).ok())
		.ok_or(invalid)
}

pub(super) fn operation(result: &Value) -> Result<Uuid> {
	validation::id(result, "id")
}
