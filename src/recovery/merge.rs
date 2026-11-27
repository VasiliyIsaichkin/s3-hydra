//! Metadata-only semantic import into a grant-bound inactive projection.
use crate::{
	replication::{self as p, event_payload::Record, journal::Context},
	security::KeyRing,
	state::{Result, StateError, database::Pool, projection::Candidate},
};
use prost::Message;
use tokio_postgres::Transaction;
use uuid::Uuid;
mod observation;
mod seed;
pub async fn prepare(pool: &Pool, context: Context, keys: &KeyRing, candidate: &Candidate, snapshot: Uuid) -> Result<()> {
	// Finish the raw local fork before any donor projection is installed.
	let db = candidate.pool(pool).get().await?;
	let semantic: bool = db
		.query_one(
			"SELECT semantic_overlay FROM hydra.projection_fork WHERE generation=$1",
			&[&candidate.generation],
		)
		.await?
		.get(0);
	drop(db);
	if !semantic {
		candidate.catch_up(pool).await?;
		let db = candidate.pool(pool).get().await?;
		db.execute(
			"UPDATE hydra.projection_fork SET semantic_overlay=true WHERE generation=$1",
			&[&candidate.generation],
		)
		.await?;
	}
	seed::load(pool, context, candidate, snapshot).await?;
	seed::selected_secrets(pool, context, keys, candidate, snapshot).await?;
	let scoped = candidate.pool(pool);
	let mut after: Option<Uuid> = None;
	loop {
		let mut db = scoped.get().await?;
		candidate.renew(&db).await?;
		let tx = db.transaction().await?;
		let rows=tx.query("WITH page AS (SELECT producer_site,identity,header,payload FROM hydra.snapshot_staging_record WHERE snapshot_id=$1 AND record_type=1 AND ($2::uuid IS NULL OR identity>uuid_send($2)) ORDER BY identity LIMIT 100), bounded AS (SELECT *,sum(octet_length(payload)+octet_length(header)) OVER(ORDER BY identity) AS bytes FROM page) SELECT producer_site,identity,header,payload FROM bounded WHERE bytes<=524288 ORDER BY identity",&[&snapshot,&after]).await?;
		if rows.is_empty() {
			break;
		}
		for row in rows {
			let origin: Uuid = row.get(0);
			let identity: Vec<u8> = row.get(1);
			let event = p::wire::uuid(&identity).map_err(|_| StateError::Peer("SNAPSHOT_EVENT_ID"))?;
			let header = p::SnapshotRecordHeader::decode(row.get::<_, Vec<u8>>(2).as_slice()).map_err(|_| StateError::Configuration)?;
			let payload = p::wire::validate_payload(&row.get::<_, Vec<u8>>(3), header.wire_schema, header.min_reader).map_err(|e| StateError::Peer(e.0))?;
			let group = if let Some(Record::ConfigMutation(v)) = payload.record.as_ref() {
				if v.control.is_some() {
					p::control::record_proposal(&tx, v).await?;
				}
				Some((
					p::wire::uuid(&v.action_id).map_err(|e| StateError::Peer(e.0))?,
					v.action_group_index as i32,
					v.action_group_count as i32,
				))
			} else {
				None
			};
			tx.execute("INSERT INTO hydra.snapshot_projection_record(generation,snapshot_id,producer_site,event_id,epoch,sequence,action_group,group_index,group_count,source_applied) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT DO NOTHING",&[&candidate.generation,&snapshot,&origin,&event,&p::wire::uuid(&header.journal_epoch).map_err(|e|StateError::Peer(e.0))?,&(header.sequence as i64),&group.map(|v|v.0),&group.map(|v|v.1),&group.map(|v|v.2),&header.source_applied]).await?;
			after = Some(event);
		}
		tx.commit().await?;
	}
	let mut last_pending = i64::MAX;
	loop {
		let mut visited = 0;
		let mut progressed = 0;
		loop {
			let (n, done) = batch(&scoped, context, keys, candidate, snapshot).await?;
			visited += n;
			progressed += done;
			if n == 0 {
				break;
			}
		}
		let db = scoped.get().await?;
		let pending: i64 = db
			.query_one(
				"SELECT count(*) FROM hydra.snapshot_projection_record WHERE generation=$1 AND snapshot_id=$2 AND state<>'applied' AND source_applied",
				&[&candidate.generation, &snapshot],
			)
			.await?
			.get(0);
		if pending == 0 {
			drop(db);
			return observation::restore(pool, candidate, snapshot).await;
		}
		if pending >= last_pending && progressed == 0 || visited == 0 {
			return Err(StateError::Peer("SNAPSHOT_PENDING_FACTS"));
		}
		last_pending = pending;
		db.execute(
			"UPDATE hydra.snapshot_projection_record SET state='ready' WHERE generation=$1 AND snapshot_id=$2 AND state='pending'",
			&[&candidate.generation, &snapshot],
		)
		.await?;
	}
}
pub(crate) async fn apply_items(tx: &Transaction<'_>, context: Context, keys: &KeyRing, items: &[p::EventPayload], sequence: i64, epoch: Uuid) -> Result<()> {
	if let Some(Record::ConfigMutation(first)) = items.first().and_then(|v| v.record.as_ref()) {
		let values = items
			.iter()
			.map(|p| match p.record.as_ref() {
				Some(Record::ConfigMutation(v)) => Ok(v.clone()),
				_ => Err(StateError::Peer("MIXED_ACTION_GROUP")),
			})
			.collect::<Result<Vec<_>>>()?;
		if values.iter().all(|v| v.control.is_some()) {
			return p::control::apply_historical_group(tx, context, keys, &values).await;
		}
		if values.len() != first.action_group_count as usize || values.len() > 64 {
			return Err(StateError::Peer("PENDING_ACTION_GROUP"));
		}
		let mut entities = std::collections::BTreeSet::new();
		for v in &values {
			entities.insert(p::config::apply_field(tx, context, keys, v).await?);
		}
		let mut entities = entities.into_iter().collect::<Vec<_>>();
		entities.sort_by_key(|(k, _)| p::config_project::order(k));
		let bindings = entities.iter().filter_map(|(k, id)| (k == "bindings").then_some(*id)).collect::<Vec<_>>();
		p::config_project::prepare_bindings(tx, &bindings).await?;
		for (kind, id) in entities {
			p::config_project::project(tx, context, keys, &kind, id, true).await?;
		}
		p::config_project::check_bindings(tx, &bindings).await?;
		return Ok(());
	}
	for payload in items {
		if let Some(Record::PrimaryChange(value)) = payload.record.as_ref() {
			p::primary::apply_historical(tx, value).await?;
		} else if let Some(Record::ResolutionReceipt(value)) = payload.record.as_ref() {
			p::resolution::receipt_historical(tx, context, value).await?;
		} else if let Some(Record::PolicyBarrier(value)) = payload.record.as_ref() {
			p::policy_barrier::apply_historical(tx, context, value).await?;
		} else {
			p::apply::record(tx, context, payload, sequence, epoch).await?;
		}
	}
	Ok(())
}
async fn batch(pool: &Pool, context: Context, keys: &KeyRing, candidate: &Candidate, snapshot: Uuid) -> Result<(usize, usize)> {
	let mut db = pool.get().await?;
	candidate.renew(&db).await?;
	let tx = db.transaction().await?;
	let result = batch_in(&tx, context, keys, candidate.generation, snapshot).await?;
	tx.commit().await?;
	Ok(result)
}
pub(super) async fn pending(pool: &Pool, context: Context, keys: &KeyRing) -> Result<bool> {
	let mut db = pool.get().await?;
	let generation = db.projection_generation().ok_or(StateError::Configuration)?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	if !tx.query_one("SELECT pg_try_advisory_xact_lock(3829910794)", &[]).await?.get::<_, bool>(0) {
		return Ok(false);
	}
	let snapshot:Option<Uuid>=tx.query_opt("SELECT snapshot_id FROM hydra.snapshot_projection_record WHERE generation=$1 AND state IN ('ready','pending') AND retry_at<=clock_timestamp() ORDER BY retry_at,snapshot_id,event_id LIMIT 1", &[&generation]).await?.map(|r|r.get(0));
	let Some(snapshot) = snapshot else { return Ok(false) };
	tx.execute("UPDATE hydra.snapshot_projection_record SET state='ready' WHERE ctid IN (SELECT ctid FROM hydra.snapshot_projection_record WHERE generation=$1 AND snapshot_id=$2 AND state='pending' AND retry_at<=clock_timestamp() ORDER BY retry_at,event_id LIMIT 16)", &[&generation,&snapshot]).await?;
	let (_, done) = batch_in(&tx, context, keys, generation, snapshot).await?;
	tx.commit().await?;
	Ok(done > 0)
}
async fn batch_in(tx: &Transaction<'_>, context: Context, keys: &KeyRing, generation: i64, snapshot: Uuid) -> Result<(usize, usize)> {
	let rows=tx.query("SELECT event_id,producer_site,epoch,sequence,action_group FROM hydra.snapshot_projection_record WHERE generation=$1 AND snapshot_id=$2 AND state='ready' ORDER BY event_id LIMIT 16 FOR UPDATE",&[&generation,&snapshot]).await?;
	let mut done = 0;
	let mut visited = std::collections::BTreeSet::new();
	for row in &rows {
		let event: Uuid = row.get(0);
		if visited.contains(&event) {
			continue;
		}
		let group: Option<Uuid> = row.get(4);
		let origin: Uuid = row.get(1);
		let items=tx.query("SELECT e.event_id,s.payload,e.group_count FROM hydra.snapshot_projection_record e JOIN hydra.snapshot_staging_record s ON s.snapshot_id=e.snapshot_id AND s.record_type=1 AND s.producer_site=e.producer_site AND s.identity=uuid_send(e.event_id) AND s.fragment=0 WHERE e.generation=$1 AND e.snapshot_id=$2 AND e.producer_site=$3 AND (($4::uuid IS NOT NULL AND e.action_group=$4) OR ($4::uuid IS NULL AND e.event_id=$5)) ORDER BY e.group_index NULLS FIRST,e.event_id LIMIT 65",&[&generation,&snapshot,&origin,&group,&event]).await?;
		let ids = items.iter().map(|r| r.get::<_, Uuid>(0)).collect::<Vec<_>>();
		visited.extend(ids.iter().copied());
		let bytes = items.iter().map(|r| r.get::<_, Vec<u8>>(1)).collect::<Vec<_>>();
		let payloads = bytes
			.iter()
			.map(|b| p::EventPayload::decode(b.as_slice()).map_err(|_| StateError::Configuration))
			.collect::<Result<Vec<_>>>()?;
		tx.batch_execute("SAVEPOINT snapshot_apply").await?;
		let result = if items.len() > 64
			|| bytes.iter().map(Vec::len).sum::<usize>() > p::wire::MAX_MESSAGE
			|| group.is_some() && items.len() != items.first().and_then(|r| r.get::<_, Option<i32>>(2)).unwrap_or(0) as usize
		{
			Err(StateError::Peer("PENDING_ACTION_GROUP"))
		} else {
			async {
				// Deferred foreign keys must fail inside this savepoint so an
				// out-of-order fact waits for its parent without losing the page.
				tx.batch_execute("SET CONSTRAINTS ALL DEFERRED").await?;
				apply_items(tx, context, keys, &payloads, row.get(3), row.get(2)).await?;
				tx.batch_execute("SET CONSTRAINTS ALL IMMEDIATE; SET CONSTRAINTS ALL DEFERRED").await?;
				Ok(())
			}
			.await
		};
		match result {
			Ok(()) => {
				tx.batch_execute("RELEASE SAVEPOINT snapshot_apply").await?;
				tx.execute(
					"UPDATE hydra.snapshot_projection_record SET state='applied',reason=NULL,attempts=attempts+1 WHERE generation=$1 AND snapshot_id=$2 AND event_id=ANY($3)",
					&[&generation, &snapshot, &ids],
				)
				.await?;
				done += ids.len();
			}
			Err(error) => {
				tx.batch_execute("ROLLBACK TO SAVEPOINT snapshot_apply; RELEASE SAVEPOINT snapshot_apply")
					.await?;
				let reason = match &error {
					StateError::Peer(s) if s.starts_with("PENDING_") || *s == "MISSING_MASTER_KEY" => *s,
					StateError::Peer("PRIMARY_SOURCE_INVARIANT") => "PENDING_BINDING_PRIMARY",
					StateError::Peer("LAST_ADMIN_INVARIANT") => "PENDING_ADMIN_PROJECTION",
					StateError::Query(s) if s == "23503" => "PENDING_DEPENDENCY",
					_ => return Err(error),
				};
				tx.execute(
					"UPDATE hydra.snapshot_projection_record SET state='pending',reason=$4,attempts=attempts+1,retry_at=clock_timestamp()+interval '30 seconds' WHERE generation=$1 AND snapshot_id=$2 AND event_id=ANY($3)",
					&[&generation, &snapshot, &ids, &reason],
				)
				.await?;
			}
		}
	}
	Ok((rows.len(), done))
}
