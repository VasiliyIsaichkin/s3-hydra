use super::{Result, StateError, types::Event};
use crate::state::database::Pool;
use deadpool_postgres::Transaction;
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub async fn insert(tx: &Transaction<'_>, event: &Event<'_>) -> Result<()> {
	if let Some(context) = crate::replication::journal::context(tx).await? {
		return crate::replication::capture::trigger(tx, context, event).await;
	}
	if event.payload.len() > 1_048_576 {
		return Err(StateError::Configuration);
	}
	let hash = Sha256::digest(event.payload).to_vec();
	tx.execute(
		"INSERT INTO outbox_event(event_id,producer_id,event_type,payload,payload_hash) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
		&[&event.id, &event.producer, &event.kind, &event.payload, &hash],
	)
	.await?;
	let row = tx
		.query_opt(
			"SELECT producer_id,event_type,payload,payload_hash::bytea FROM outbox_event WHERE event_id=$1",
			&[&event.id],
		)
		.await?
		.ok_or(StateError::Conflict)?;
	if row.get::<_, Uuid>(0) != event.producer
		|| row.get::<_, &str>(1) != event.kind
		|| row.get::<_, Vec<u8>>(2) != event.payload
		|| row.get::<_, Vec<u8>>(3) != hash
	{
		return Err(StateError::Conflict);
	}
	Ok(())
}
pub async fn publish(pool: &Pool, limit: i64) -> Result<Vec<(Uuid, i64)>> {
	if !(1..=256).contains(&limit) {
		return Err(StateError::Configuration);
	}
	let mut client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = client.transaction().await?;
	if crate::replication::journal::context(&tx).await?.is_some() {
		drop(tx);
		drop(client);
		return crate::replication::journal::publish(pool, limit.min(100)).await;
	}
	let state = tx
		.query_one("SELECT epoch,last_sequence::bigint FROM publication_state WHERE singleton FOR UPDATE", &[])
		.await?;
	let epoch: Uuid = state.get(0);
	let mut seq: i64 = state.get(1);
	let rows = tx
		.query(
			"SELECT event_id,payload,payload_hash::bytea FROM outbox_event WHERE publication_seq IS NULL ORDER BY event_id LIMIT $1 FOR UPDATE",
			&[&limit],
		)
		.await?;
	let mut result = Vec::new();
	for row in rows {
		seq = seq.checked_add(1).ok_or(StateError::Conflict)?;
		let id: Uuid = row.get(0);
		let payload: Vec<u8> = row.get(1);
		let hash: Vec<u8> = row.get(2);
		if Sha256::digest(&payload).to_vec() != hash {
			return Err(StateError::Conflict);
		}
		tx.execute(
			"INSERT INTO published_event(epoch,sequence,event_id,canonical_bytes,payload_hash) VALUES($1,$2,$3,$4,$5)",
			&[&epoch, &seq, &id, &payload, &hash],
		)
		.await?;
		tx.execute("UPDATE outbox_event SET publication_seq=$2 WHERE event_id=$1", &[&id, &seq]).await?;
		result.push((id, seq));
	}
	tx.execute("UPDATE publication_state SET last_sequence=$1 WHERE singleton", &[&seq]).await?;
	tx.commit().await.map_err(|_| StateError::CommitUnknown)?;
	Ok(result)
}
