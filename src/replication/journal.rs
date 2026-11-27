use super::{Clock, EventPayload, JournalEvent, wire};
use crate::state::database::Pool;
use crate::state::{Result, StateError};
use prost::Message;
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

#[derive(Clone, Copy)]
pub struct Context {
	pub installation: Uuid,
	pub site: Uuid,
	pub primary: Uuid,
}

pub async fn context(tx: &Transaction<'_>) -> Result<Option<Context>> {
	let row = tx
		.query_opt("SELECT installation_id,site_id,primary_site_id FROM peer_local_state WHERE enabled", &[])
		.await?;
	let Some(row) = row else { return Ok(None) };
	let context = Context {
		installation: row.get(0),
		site: row.get(1),
		primary: row.get(2),
	};
	// Indexed durable seeds after restart; no clock row is locked or updated.
	for row in tx.query("SELECT utc,counter FROM (SELECT (event_clock).utc_ms AS utc,(event_clock).logical_counter AS counter FROM outbox_event WHERE payload_format='protobuf_event_v1' ORDER BY (event_clock).utc_ms DESC,(event_clock).logical_counter DESC LIMIT 1) own UNION ALL SELECT max_clock_ms,max_clock_counter FROM peer_state UNION ALL SELECT clock_ms,clock_counter FROM hydra.journal_floor",&[]).await? {
		super::clock::observe(&Clock {utc_ms:row.get(0),logical_counter:row.get::<_,i64>(1) as u64,site_id:context.site.as_bytes().to_vec(),action_id:context.installation.as_bytes().to_vec()});
	}
	Ok(Some(context))
}

#[allow(
	clippy::too_many_arguments,
	reason = "Explicit transaction, identity and immutable wire fields keep journal call sites auditable"
)]
pub async fn append(
	tx: &Transaction<'_>,
	context: Context,
	id: Uuid,
	producer: Uuid,
	kind: &str,
	payload: &EventPayload,
	clock: &Clock,
	group: Option<Uuid>,
) -> Result<()> {
	let bytes = payload.encode_to_vec();
	if bytes.is_empty() || bytes.len() > wire::MAX_EVENT || payload.record.is_none() {
		return Err(StateError::Peer("EVENT_SIZE_OR_RECORD"));
	}
	if kind != super::receive::kind(payload)
		|| clock.site_id != context.site.as_bytes()
		|| super::receive::event_clock(payload).is_some_and(|value| value != clock)
	{
		return Err(StateError::Peer("EVENT_METADATA_MISMATCH"));
	}
	let hash = Sha256::digest(&bytes).to_vec();
	let utc = clock.utc_ms;
	let counter = i64::try_from(clock.logical_counter).map_err(|_| StateError::Configuration)?;
	let action = wire::uuid(&clock.action_id).map_err(|e| StateError::Peer(e.0))?;
	tx.execute("INSERT INTO outbox_event(event_id,producer_id,event_type,payload,payload_hash,payload_format,producer_site,wire_schema,min_reader,enqueue_order,action_group,event_clock) VALUES($1,$2,$3,$4,$5,'protobuf_event_v1',$6,3,3,nextval('outbox_enqueue_order'),$7,ROW($8::bigint,$9::bigint,$6,$10)::action_clock) ON CONFLICT DO NOTHING",&[&id,&producer,&kind,&bytes,&hash,&context.site,&group,&utc,&counter,&action]).await?;
	let row = tx
		.query_one(
			"SELECT producer_site,payload,payload_hash::bytea,payload_format,producer_id,event_type,action_group,(event_clock).utc_ms,(event_clock).logical_counter,(event_clock).action_id FROM outbox_event WHERE event_id=$1",
			&[&id],
		)
		.await?;
	if row.get::<_, Option<Uuid>>(0) != Some(context.site)
		|| row.get::<_, Vec<u8>>(1) != bytes
		|| row.get::<_, Vec<u8>>(2) != hash
		|| row.get::<_, String>(3) != "protobuf_event_v1"
		|| row.get::<_, Uuid>(4) != producer
		|| row.get::<_, String>(5) != kind
		|| row.get::<_, Option<Uuid>>(6) != group
		|| row.get::<_, i64>(7) != utc
		|| row.get::<_, i64>(8) != counter
		|| row.get::<_, Uuid>(9) != action
	{
		return Err(StateError::Conflict);
	}
	tx.execute("SELECT pg_notify('hydra_peer_outbox','')", &[]).await?;
	Ok(())
}

pub async fn publish(pool: &Pool, limit: i64) -> Result<Vec<(Uuid, i64)>> {
	if !(1..=100).contains(&limit) {
		return Err(StateError::Configuration);
	}
	let mut client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = client.transaction().await?;
	let context = context(&tx).await?.ok_or(StateError::Configuration)?;
	let position = tx
		.query_one("SELECT epoch,last_sequence::bigint FROM publication_state WHERE singleton FOR UPDATE", &[])
		.await?;
	let epoch: Uuid = position.get(0);
	let mut sequence: i64 = position.get(1);
	let pending=tx.query("WITH candidates AS (SELECT event_id,enqueue_order,octet_length(payload)+256 AS size FROM outbox_event WHERE payload_format='protobuf_event_v1' AND publication_seq IS NULL ORDER BY enqueue_order LIMIT $1), bounded AS (SELECT event_id,enqueue_order,sum(size) OVER(ORDER BY enqueue_order) AS total FROM candidates) SELECT o.event_id,o.producer_site,o.payload,o.payload_hash::bytea,o.wire_schema,o.min_reader FROM bounded b JOIN outbox_event o ON o.event_id=b.event_id WHERE b.total<=$2 ORDER BY b.enqueue_order FOR UPDATE OF o",&[&limit,&(wire::MAX_MESSAGE as i64)]).await?;
	let mut published = Vec::with_capacity(pending.len());
	for row in pending {
		let id: Uuid = row.get(0);
		let site: Uuid = row.get(1);
		let payload: Vec<u8> = row.get(2);
		let hash: Vec<u8> = row.get(3);
		if site != context.site || Sha256::digest(&payload).to_vec() != hash {
			return Err(StateError::Conflict);
		}
		sequence = sequence.checked_add(1).ok_or(StateError::Peer("SEQUENCE_EXHAUSTED"))?;
		let mut envelope = JournalEvent {
			installation_id: context.installation.as_bytes().to_vec(),
			producer_site_id: site.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			sequence: sequence as u64,
			event_id: id.as_bytes().to_vec(),
			schema_version: row.get::<_, i32>(4) as u32,
			min_reader_version: row.get::<_, i32>(5) as u32,
			payload_bytes: payload,
			envelope_sha256: vec![],
		};
		envelope.envelope_sha256 = wire::envelope_hash(&envelope).map_err(|e| StateError::Peer(e.0))?;
		let bytes = envelope.encode_to_vec();
		tx.execute("INSERT INTO published_event(epoch,sequence,event_id,canonical_bytes,payload_hash,payload_format,envelope_hash) VALUES($1,$2,$3,$4,$5,'protobuf_event_v1',$6)",&[&epoch,&sequence,&id,&bytes,&hash,&envelope.envelope_sha256]).await?;
		tx.execute("UPDATE outbox_event SET publication_seq=$2 WHERE event_id=$1", &[&id, &sequence])
			.await?;
		published.push((id, sequence));
	}
	tx.execute("UPDATE publication_state SET last_sequence=$1 WHERE singleton", &[&sequence])
		.await?;
	crate::state::commit(tx).await?;
	Ok(published)
}

pub async fn pull(pool: &Pool, epoch: Uuid, after: u64, event_limit: usize, byte_limit: usize) -> Result<super::JournalResult> {
	use super::journal_result::Result as Outcome;
	if event_limit == 0 || event_limit > wire::MAX_EVENTS || byte_limit > wire::MAX_MESSAGE || byte_limit == 0 || after > i64::MAX as u64 {
		return Err(StateError::Configuration);
	}
	let client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let position=client.query_one("SELECT s.epoch,s.last_sequence::bigint,GREATEST(COALESCE((SELECT min(sequence) FROM published_event WHERE payload_format='protobuf_event_v1'),1),COALESCE((SELECT f.retained_floor FROM hydra.journal_floor f JOIN peer_local_state l ON l.site_id=f.producer_site WHERE f.epoch=s.epoch),1))::bigint FROM publication_state s",&[]).await?;
	let current: Uuid = position.get(0);
	let last: i64 = position.get(1);
	let oldest: i64 = position.get(2);
	let problem = |code: &str| super::JournalResult {
		result: Some(Outcome::Problem(super::JournalProblem {
			code: code.into(),
			expected_sequence: after.saturating_add(1),
			oldest_available_sequence: oldest as u64,
			safe_reason: code.into(),
		})),
	};
	if epoch != current {
		return Ok(problem("JOURNAL_EPOCH_MISMATCH"));
	}
	if after > last as u64 {
		return Ok(problem("PUBLISHED_PREFIX_ROLLBACK"));
	}
	if after + 1 < oldest as u64 {
		return Ok(problem("RETAINED_GAP"));
	}
	let rows=client.query("WITH candidates AS (SELECT sequence,octet_length(canonical_bytes)+6 AS size FROM published_event WHERE epoch=$1 AND sequence>$2 AND payload_format='protobuf_event_v1' ORDER BY sequence LIMIT $3), bounded AS (SELECT sequence,sum(size) OVER(ORDER BY sequence) AS total,row_number() OVER(ORDER BY sequence) AS ordinal FROM candidates) SELECT p.canonical_bytes,p.sequence::bigint FROM bounded b JOIN published_event p ON p.epoch=$1 AND p.sequence=b.sequence WHERE b.total<=$4 OR b.ordinal=1 ORDER BY p.sequence",&[&epoch,&(after as i64),&(event_limit as i64),&(byte_limit as i64)]).await?;
	if rows.is_empty() && after < last as u64 {
		return Ok(problem("RETAINED_GAP"));
	}
	let mut batch = super::EventBatch { events: vec![] };
	for (expected, row) in (after + 1..).zip(rows) {
		if row.get::<_, i64>(1) as u64 != expected {
			return Ok(problem("RETAINED_GAP"));
		}
		let bytes: Vec<u8> = row.get(0);
		batch.events.push(bytes);
		if batch.encoded_len() > byte_limit {
			batch.events.pop();
			if batch.events.is_empty() {
				return Ok(problem("PEER_LIMIT_INCOMPATIBLE"));
			}
			break;
		}
	}
	Ok(super::JournalResult {
		result: Some(Outcome::Batch(batch)),
	})
}
