use crate::{
	replication::{self as p, event_payload::Record, journal::Context},
	security::KeyRing,
	state::{Result, StateError, database::Pool, projection::Candidate},
};
use tokio_postgres::Transaction;
use uuid::Uuid;
pub async fn catch_up(pool: &Pool, context: Context, keys: &KeyRing, candidate: &Candidate) -> Result<usize> {
	let mut total = 0;
	let scoped = candidate.pool(pool);
	for _ in 0..64 {
		let mut db = scoped.get().await?;
		candidate.renew(&db).await?;
		let tx = db.transaction().await?;
		let n = step(&tx, context, keys, candidate).await?;
		tx.commit().await?;
		total += n;
		if n == 0 {
			break;
		}
	}
	Ok(total)
}
pub async fn activate(pool: &Pool, context: Context, keys: &KeyRing, candidate: &Candidate) -> Result<()> {
	let active:bool=pool.get().await?.query_one("SELECT EXISTS(SELECT 1 FROM hydra.projection_state s JOIN hydra.projection_generation g ON g.generation=s.active_generation JOIN hydra.projection_fork f ON f.generation=g.generation WHERE g.generation=$1 AND g.recovery_operation_id=$2 AND g.state='active' AND f.phase='complete')",&[&candidate.generation,&candidate.operation]).await?.get(0);
	if active {
		return Ok(());
	}
	let mut db = candidate.pool(pool).get().await?;
	let tx = db.transaction().await?;
	// Fence first. No row needed by writers is locked before this barrier.
	tx.query_one("SELECT pg_advisory_xact_lock(3829910790)", &[]).await?;
	let remaining: i64 = tx
		.query_one(
			"SELECT count(*) FROM hydra.projection_delta WHERE target_generation=$1 AND NOT applied",
			&[&candidate.generation],
		)
		.await?
		.get(0);
	if remaining > 4096 {
		return Err(StateError::Peer("OVERLAY_CATCHUP_REQUIRED"));
	}
	loop {
		if step(&tx, context, keys, candidate).await? == 0 {
			break;
		}
	}
	crate::state::topology::check_candidate(&tx).await?;
	tx.query_one(
		"SELECT hydra.hydra_activate_projection($1,$2,$3,$4)",
		&[&candidate.generation, &candidate.operation, &candidate.worker, &candidate.token],
	)
	.await?;
	tx.execute("INSERT INTO hydra.snapshot_pin(snapshot_id,kind,pin_id) SELECT DISTINCT snapshot_id,'semantic_base',snapshot_id FROM hydra.peer_snapshot_frontier WHERE generation=$1 ON CONFLICT DO NOTHING",&[&candidate.generation]).await?;
	tx.commit().await.map_err(|_| StateError::CommitUnknown)
}
async fn step(tx: &Transaction<'_>, context: Context, keys: &KeyRing, candidate: &Candidate) -> Result<usize> {
	let batch = tx
		.query_opt(
			"SELECT transaction_id::text FROM hydra.projection_delta WHERE target_generation=$1 AND NOT applied GROUP BY transaction_id ORDER BY min(id) LIMIT 1",
			&[&candidate.generation],
		)
		.await?;
	let Some(batch) = batch else { return Ok(0) };
	let xid: String = batch.get(0);
	let rows=tx.query("SELECT relation_name,row_value FROM hydra.projection_delta d JOIN hydra.projection_fork f ON f.generation=d.target_generation WHERE d.target_generation=$1 AND d.transaction_id=$2::text::xid8 AND NOT d.applied AND d.operation<>'DELETE' AND d.relation_name IN ('outbox_event','inbox_event') AND NOT pg_visible_in_snapshot(d.transaction_id,f.local_snapshot) ORDER BY d.id LIMIT 201",&[&candidate.generation,&xid]).await?;
	if rows.len() > 200 {
		return Err(StateError::Peer("OVERLAY_EVENT_LIMIT"));
	}
	let epoch: Uuid = tx.query_one("SELECT epoch FROM publication_state", &[]).await?.get(0);
	let mut events = std::collections::BTreeMap::new();
	let mut size = 0usize;
	for row in rows {
		let kind: String = row.get(0);
		let value: serde_json::Value = row.get(1);
		if kind == "outbox_event" && value["payload_format"] != "protobuf_event_v1" || kind == "inbox_event" && value["state"] != "applied" {
			continue;
		}
		let raw = value[if kind == "outbox_event" { "payload" } else { "payload_bytes" }]
			.as_str()
			.ok_or(StateError::Configuration)?;
		let bytes = hex(raw.strip_prefix("\\x").ok_or(StateError::Configuration)?)?;
		size += bytes.len();
		if size > p::wire::MAX_MESSAGE {
			return Err(StateError::Peer("OVERLAY_EVENT_BYTES"));
		}
		let schema = value["wire_schema"].as_u64().ok_or(StateError::Configuration)? as u32;
		let reader = value["min_reader"].as_u64().ok_or(StateError::Configuration)? as u32;
		let payload = p::wire::validate_payload(&bytes, schema, reader).map_err(|e| StateError::Peer(e.0))?;
		let id = Uuid::parse_str(value["event_id"].as_str().ok_or(StateError::Configuration)?).map_err(|_| StateError::Configuration)?;
		events.insert(id, (payload, epoch));
	}
	let mut groups: std::collections::BTreeMap<(u8, Uuid, Uuid), Vec<p::EventPayload>> = std::collections::BTreeMap::new();
	for (id, (payload, _)) in events {
		let clock = p::receive::event_clock(&payload).ok_or(StateError::Peer("CLOCK_MISSING"))?;
		let origin = p::wire::uuid(&clock.site_id).map_err(|e| StateError::Peer(e.0))?;
		let (priority, group) = match payload.record.as_ref() {
			Some(Record::PrimaryChange(_)) => (0, id),
			Some(Record::ConfigMutation(v)) => (1, p::wire::uuid(&v.action_id).map_err(|e| StateError::Peer(e.0))?),
			Some(Record::ObjectCommit(_) | Record::ObservedChange(_)) => (2, id),
			Some(Record::HeadProjection(_) | Record::CatalogReady(_)) => (4, id),
			_ => (3, id),
		};
		groups.entry((priority, origin, group)).or_default().push(payload);
	}
	let mut pending = groups.into_values().collect::<Vec<_>>();
	for group in &mut pending {
		group.sort_by_key(|p| match p.record.as_ref() {
			Some(Record::ConfigMutation(v)) => v.action_group_index,
			_ => 0,
		});
	}
	for _ in 0..8 {
		let before = pending.len();
		let mut next = Vec::new();
		for group in pending {
			tx.batch_execute("SAVEPOINT overlay_semantic").await?;
			match super::merge::apply_items(tx, context, keys, &group, 0, epoch).await {
				Ok(()) => {
					tx.batch_execute("RELEASE SAVEPOINT overlay_semantic").await?;
				}
				Err(error) => {
					tx.batch_execute("ROLLBACK TO SAVEPOINT overlay_semantic; RELEASE SAVEPOINT overlay_semantic")
						.await?;
					if matches!(&error,StateError::Peer(s) if s.starts_with("PENDING_")) || matches!(&error,StateError::Query(s) if s=="23503") {
						next.push(group)
					} else {
						return Err(error);
					}
				}
			}
		}
		pending = next;
		if pending.is_empty() {
			break;
		}
		if pending.len() == before {
			return Err(StateError::Peer("PENDING_OVERLAY_DEPENDENCY"));
		}
	}
	if !pending.is_empty() {
		return Err(StateError::Peer("PENDING_OVERLAY_DEPENDENCY"));
	}
	tx.execute(
		"UPDATE hydra.projection_delta SET semantic_ready=true WHERE target_generation=$1 AND transaction_id=$2::text::xid8 AND NOT applied",
		&[&candidate.generation, &xid],
	)
	.await?;
	let n: i64 = tx
		.query_one(
			"SELECT hydra.hydra_apply_projection_delta($1,$2,$3,$4,4096)",
			&[&candidate.generation, &candidate.operation, &candidate.worker, &candidate.token],
		)
		.await?
		.get(0);
	Ok(n as usize)
}
fn hex(s: &str) -> Result<Vec<u8>> {
	if !s.len().is_multiple_of(2) || s.len() > 2 * p::wire::MAX_EVENT {
		return Err(StateError::Configuration);
	}
	(0..s.len())
		.step_by(2)
		.map(|i| u8::from_str_radix(&s[i..i + 2], 16).map_err(|_| StateError::Configuration))
		.collect()
}
