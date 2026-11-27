use crate::{
	replication as p,
	security::KeyRing,
	state::{Result, StateError},
};
use tokio_postgres::Transaction;
use uuid::Uuid;

/// The topology transition is offline and atomic. Only bounded configuration
/// metadata is seeded here; object history is handled by the paged worker.
pub(super) async fn seed(tx: &Transaction<'_>, keys: &KeyRing, installation: Uuid) -> Result<()> {
	let mut count = 0usize;
	for (kind, table, key) in [
		("users", "ui_user", "id"),
		("buckets", "virtual_bucket", "id"),
		("principals", "s3_principal", "id"),
		("keys", "key_material", "id"),
		("credentials", "backend_credential", "profile_id"),
		("sources", "source_connection", "id"),
		("bindings", "virtual_bucket", "id"),
	] {
		let mut after = Uuid::nil();
		loop {
			let rows = tx
				.query(&format!("SELECT {key} FROM {table} WHERE {key}>$1 ORDER BY {key} LIMIT 32"), &[&after])
				.await?;
			if rows.is_empty() {
				break;
			}
			count = count.checked_add(rows.len()).ok_or(StateError::Configuration)?;
			if count > 1024 {
				return Err(StateError::Peer("PEER_BOOTSTRAP_CONFIG_LIMIT"));
			}
			for row in rows {
				after = row.get(0);
				p::config::capture(tx, keys, kind, after, Uuid::new_v4()).await?;
			}
		}
	}
	p::config::capture(tx, keys, "settings", installation, Uuid::new_v4()).await?;
	let bytes: i64 = tx
		.query_one(
			"SELECT COALESCE(sum(octet_length(payload)),0)::bigint FROM outbox_event WHERE payload_format='protobuf_event_v1'",
			&[],
		)
		.await?
		.get(0);
	if bytes > 16 * 1024 * 1024 {
		return Err(StateError::Peer("PEER_BOOTSTRAP_CONFIG_BYTES_LIMIT"));
	}
	Ok(())
}
