use super::{ApiError, Management, Result, validation as v};
use serde_json::Value;
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(super) async fn change(state: &Management, tx: &Transaction<'_>, method: &str, id: Uuid, body: &Value) -> Result<(u16, Value)> {
	v::fields(body, &["name"], &["name"])?;
	let name = v::string(body, "name", 1, 200)?;
	let conflict: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM site_metadata WHERE name=$1 AND id<>$2 AND NOT deleted) OR EXISTS(SELECT 1 FROM site WHERE name=$1 AND id<>$2 AND NOT deleted)",
			&[&name, &id],
		)
		.await?
		.get(0);
	if conflict {
		return Err(ApiError::new(409, "SiteNameConflict").reason("Имя уже занято другой площадкой".into()));
	}
	tx.execute(
		"INSERT INTO site_metadata(id,name) VALUES($1,$2) ON CONFLICT(id) DO UPDATE SET name=excluded.name,public_revision=gen_random_uuid(),deleted=false",
		&[&id, &name],
	)
	.await?;
	crate::replication::config::capture(tx, &state.keyring, "sites", id, Uuid::new_v4()).await?;
	let status = if method == "POST" { 201 } else { 200 };
	Ok((status, super::status::site(tx, id, state.recovery.site).await?))
}

pub(super) fn peer_not_configured() -> ApiError {
	ApiError::new(409, "PeerNotConfigured").reason("Для площадки ещё не настроено межплощадочное соединение".into())
}
