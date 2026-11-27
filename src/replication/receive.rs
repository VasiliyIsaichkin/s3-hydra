use super::{
	BatchAck, BatchResult, Clock, EventBatch, EventPayload, JournalEvent, JournalProblem, batch_result, event_payload::Record, journal::Context, wire,
};
use crate::state::database::Pool;
use crate::state::{Result, StateError};
use deadpool_postgres::Transaction;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, time::Duration};
use uuid::Uuid;

pub fn problem(code: &str, expected: u64, oldest: u64) -> BatchResult {
	BatchResult {
		result: Some(batch_result::Result::Problem(JournalProblem {
			code: code.into(),
			expected_sequence: expected,
			oldest_available_sequence: oldest,
			safe_reason: code.into(),
		})),
	}
}
pub fn kind(payload: &EventPayload) -> &'static str {
	match payload.record.as_ref() {
		Some(Record::ObjectCommit(_)) => "object_commit",
		Some(Record::ReplicaUpdate(_)) => "replica_update",
		Some(Record::ConfigMutation(_)) => "config_mutation",
		Some(Record::MultipartSession(_)) => "multipart_session",
		Some(Record::MultipartPart(_)) => "multipart_part",
		Some(Record::ObservedChange(_)) => "observed_change",
		Some(Record::HeadResolution(_)) => "head_resolution",
		Some(Record::ResolutionReceipt(_)) => "resolution_receipt",
		Some(Record::CapabilityRequirement(_)) => "capability_requirement",
		Some(Record::MultipartSource(_)) => "multipart_source",
		Some(Record::SourceReadiness(_)) => "source_readiness",
		Some(Record::CapabilityEvidence(_)) => "capability_evidence",
		Some(Record::BindingState(_)) => "binding_state",
		Some(Record::CatalogReady(_)) => "catalog_ready",
		Some(Record::HeadProjection(_)) => "head_projection",
		None => "unknown",
		Some(Record::VersionProjection(_)) => "version_projection",
		Some(Record::NativeAlias(_)) => "native_alias",
		Some(Record::PrimaryChange(_)) => "primary_change",
		Some(Record::MultipartOwnership(_)) => "multipart_ownership",
		Some(Record::PolicyBarrier(_)) => "policy_barrier",
		Some(Record::SiteRetirement(_)) => "site_retirement",
	}
}
pub fn event_clock(payload: &EventPayload) -> Option<&Clock> {
	match payload.record.as_ref()? {
		Record::ObjectCommit(v) => v.commit_clock.as_ref(),
		Record::ReplicaUpdate(v) => v.clock.as_ref(),
		Record::ConfigMutation(v) => v.clock.as_ref(),
		Record::MultipartSession(v) => v.state_clock.as_ref(),
		Record::MultipartPart(v) => v.commit_clock.as_ref(),
		Record::ObservedChange(v) => v.change.as_ref()?.commit_clock.as_ref(),
		Record::HeadResolution(v) => v.selection_clock.as_ref(),
		Record::ResolutionReceipt(v) => v.clock.as_ref(),
		Record::CapabilityRequirement(v) => v.first_seen_clock.as_ref(),
		Record::MultipartSource(v) => v.state_clock.as_ref(),
		Record::SourceReadiness(v) => v.clock.as_ref(),
		Record::CapabilityEvidence(v) => v.clock.as_ref(),
		Record::BindingState(v) => v.clock.as_ref(),
		Record::CatalogReady(v) => v.clock.as_ref(),
		Record::HeadProjection(v) => v.clock.as_ref(),
		Record::VersionProjection(v) => v.clock.as_ref(),
		Record::NativeAlias(v) => v.clock.as_ref(),
		Record::PrimaryChange(v) => v.clock.as_ref(),
		Record::MultipartOwnership(v) => v.clock.as_ref(),
		Record::PolicyBarrier(v) => v.clock.as_ref(),
		Record::SiteRetirement(v) => v.clock.as_ref(),
	}
}

struct Incoming {
	event: JournalEvent,
	kind: &'static str,
	group: Option<Uuid>,
	index: Option<i32>,
	count: Option<i32>,
	clock: Option<Clock>,
	fact: Option<(String, i64)>,
}
async fn gate(tx: Transaction<'_>, sender: Uuid, code: &'static str, expected: i64) -> Result<BatchResult> {
	tx.execute(
		"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason=$2,gate_revision=gate_revision+1 WHERE remote_site_id=$1",
		&[&sender, &code],
	)
	.await?;
	crate::state::commit(tx).await?;
	Ok(problem(code, expected as u64, 0))
}

pub async fn accept(pool: &Pool, context: Context, sender: Uuid, batch: &EventBatch, absence: Duration) -> Result<BatchResult> {
	accept_inner(pool, context, sender, batch, absence, None).await
}
pub(crate) async fn recovery(
	pool: &Pool,
	context: Context,
	sender: Uuid,
	batch: &EventBatch,
	absence: Duration,
	permit: &crate::recovery::permit::Permit,
) -> Result<BatchResult> {
	accept_inner(pool, context, sender, batch, absence, Some(permit)).await
}
async fn accept_inner(
	pool: &Pool,
	context: Context,
	sender: Uuid,
	batch: &EventBatch,
	absence: Duration,
	permit: Option<&crate::recovery::permit::Permit>,
) -> Result<BatchResult> {
	use prost::Message;
	if batch.events.len() > wire::MAX_EVENTS || batch.encoded_len() > wire::MAX_MESSAGE {
		return Err(StateError::Peer("BATCH_LIMIT"));
	}
	let mut incoming = Vec::with_capacity(batch.events.len());
	let mut invalid = None;
	for raw in &batch.events {
		let (event, payload) = match wire::decode_event(raw) {
			Ok(v) => v,
			Err(e) => {
				invalid = Some(e.0);
				break;
			}
		};
		if event.installation_id != context.installation.as_bytes() || event.producer_site_id != sender.as_bytes() {
			return Err(StateError::Peer("PRODUCER_IDENTITY_MISMATCH"));
		}
		let record_kind = kind(&payload);
		let (group, index, count) = if let Some(Record::ConfigMutation(v)) = &payload.record {
			if v.action_group_count == 0 || v.action_group_count > 64 || v.action_group_index >= v.action_group_count {
				return Err(StateError::Peer("ACTION_GROUP_BOUNDS"));
			}
			(
				Some(wire::uuid(&v.action_id).map_err(|e| StateError::Peer(e.0))?),
				Some(v.action_group_index as i32),
				Some(v.action_group_count as i32),
			)
		} else {
			(None, None, None)
		};
		let clock = event_clock(&payload).cloned();
		if clock.as_ref().is_some_and(|c| c.site_id != sender.as_bytes()) {
			return Err(StateError::Peer("PRODUCER_CLOCK_MISMATCH"));
		}
		if let Some(clock) = &clock
			&& (clock.logical_counter > i64::MAX as u64 || wire::uuid(&clock.site_id).is_err() || wire::uuid(&clock.action_id).is_err())
		{
			return Err(StateError::Peer("CLOCK_BOUNDS"));
		}
		incoming.push(Incoming {
			fact: super::facts::identity(&payload)?,
			event,
			kind: record_kind,
			group,
			index,
			count,
			clock,
		});
	}
	let mut client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = client.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	if let Some(permit) = permit {
		permit.check(&tx, context, sender).await?;
	}
	let row=tx.query_opt("SELECT remote_epoch,received_seq::bigint,applied_seq::bigint,mode,gate_reason,hydra.peer_absence_expired(last_seen,clock_timestamp(),$2) FROM peer_state WHERE remote_site_id=$1 FOR UPDATE",&[&sender,&i64::try_from(absence.as_millis()).map_err(|_|StateError::Configuration)?]).await?.ok_or(StateError::Peer("UNKNOWN_PEER"))?;
	let known_epoch: Option<Uuid> = row.get(0);
	let received: i64 = row.get(1);
	let applied: i64 = row.get(2);
	if permit.is_none() && row.get::<_, String>(3) == "manual_rejoin_required" {
		return Ok(problem(
			row.get::<_, Option<String>>(4).as_deref().unwrap_or("MANUAL_REJOIN_REQUIRED"),
			received.saturating_add(1) as u64,
			0,
		));
	}
	if permit.is_none() && row.get::<_, bool>(5) {
		return gate(tx, sender, "ABSENCE_THRESHOLD", received.saturating_add(1)).await;
	}
	if let Some(code) = invalid {
		return gate(tx, sender, code, received.saturating_add(1)).await;
	}
	let epoch = incoming
		.first()
		.map(|v| wire::uuid(&v.event.journal_epoch))
		.transpose()
		.map_err(|e| StateError::Peer(e.0))?
		.or(known_epoch);
	if known_epoch.is_some() && epoch != known_epoch {
		return gate(tx, sender, "JOURNAL_EPOCH_MISMATCH", received.saturating_add(1)).await;
	}
	if incoming
		.iter()
		.any(|v| Some(v.event.journal_epoch.as_slice()) != epoch.as_ref().map(|e| e.as_bytes().as_slice()))
	{
		return gate(tx, sender, "MIXED_JOURNAL_EPOCHS", received.saturating_add(1)).await;
	}
	let Some(epoch) = epoch else {
		return Ok(problem("HELLO_REQUIRED", 1, 0));
	};
	let raw_received = received;
	let checkpoint = crate::recovery::frontier::checkpoint(&*tx, sender, epoch).await?;
	let segmented = checkpoint.is_some();
	let received = checkpoint.as_ref().map_or(received, |s| received.max(s.segment_received_through as i64));
	let ids: Vec<Uuid> = incoming.iter().map(|v| wire::uuid(&v.event.event_id).expect("validated UUID")).collect();
	let sequences: Vec<i64> = incoming.iter().map(|v| v.event.sequence as i64).collect();
	let rows=tx.query("WITH incoming AS (SELECT * FROM unnest($3::uuid[],$4::bigint[],$5::bytea[]) WITH ORDINALITY AS i(id,seq,raw,ordinal)) SELECT i.ordinal::bigint,COALESCE(by_id.sender_site,compact_id.producer_site),COALESCE(by_id.epoch,compact_id.epoch),COALESCE(by_id.sequence,compact_id.sequence)::bigint,COALESCE(by_pos.event_id,compact_pos.event_id),COALESCE(by_pos.canonical_bytes=i.raw,compact_pos.canonical_hash=sha256(i.raw),false) FROM incoming i LEFT JOIN inbox_event by_id ON by_id.event_id=i.id LEFT JOIN inbox_event by_pos ON by_pos.sender_site=$1 AND by_pos.epoch=$2 AND by_pos.sequence=i.seq LEFT JOIN hydra.compact_event_identity compact_id ON compact_id.event_id=i.id LEFT JOIN hydra.compact_event_identity compact_pos ON compact_pos.producer_site=$1 AND compact_pos.epoch=$2 AND compact_pos.sequence=i.seq",&[&sender,&epoch,&ids,&sequences,&batch.events]).await?;
	// Guard the actual PG result, including future changes to this query. The
	// final identity query must compare large stored envelopes inside PG.
	let returned_bytea: usize = rows
		.iter()
		.map(|row| {
			row.columns()
				.iter()
				.enumerate()
				.filter(|(_, column)| column.type_() == &tokio_postgres::types::Type::BYTEA)
				.map(|(i, _)| row.get::<_, Option<&[u8]>>(i).map_or(0, <[u8]>::len))
				.sum::<usize>()
		})
		.sum();
	if returned_bytea > wire::MAX_MESSAGE {
		return Err(StateError::Peer("IDENTITY_RESULT_BYTES_LIMIT"));
	}
	let mut expected = received.checked_add(1).ok_or(StateError::Peer("SEQUENCE_EXHAUSTED"))?;
	let mut duplicates = vec![false; incoming.len()];
	for row in rows {
		let index = usize::try_from(row.get::<_, i64>(0) - 1).map_err(|_| StateError::Configuration)?;
		let sequence = *sequences.get(index).ok_or(StateError::Configuration)?;
		let producer: Option<Uuid> = row.get(1);
		if producer.is_some() && (producer, row.get::<_, Option<Uuid>>(2), row.get::<_, Option<i64>>(3)) != (Some(sender), Some(epoch), Some(sequence)) {
			return gate(tx, sender, "EVENT_ID_EQUIVOCATION", expected).await;
		}
		if let Some(stored_id) = row.get::<_, Option<Uuid>>(4) {
			if stored_id != ids[index] || !row.get::<_, bool>(5) {
				return gate(tx, sender, "CANONICAL_BYTES_CONFLICT", expected).await;
			}
			duplicates[index] = true;
		}
	}
	let mut tail = Vec::new();
	let mut in_batch = HashMap::new();
	for (index, value) in incoming.iter().enumerate() {
		let sequence = value.event.sequence as i64;
		let raw = &batch.events[index];
		if duplicates[index] {
			continue;
		}
		if let Some(previous) = in_batch.get(&sequence) {
			if *previous != index && batch.events[*previous] != *raw {
				return gate(tx, sender, "BATCH_EQUIVOCATION", expected).await;
			}
			continue;
		}
		if sequence < expected {
			return gate(tx, sender, "RETAINED_HASH_MISSING", expected).await;
		}
		if sequence != expected {
			return Ok(problem("OUT_OF_ORDER_RETRY", expected as u64, 0));
		}
		in_batch.insert(sequence, index);
		tail.push(index);
		expected = expected.checked_add(1).ok_or(StateError::Peer("SEQUENCE_EXHAUSTED"))?;
	}
	let group_ids: Vec<Uuid> = incoming.iter().filter_map(|v| v.group).collect();
	let mut groups: HashMap<Uuid, i32> = tx
		.query(
			"SELECT action_id,expected_count FROM peer_config_group WHERE producer_site=$1 AND action_id=ANY($2)",
			&[&sender, &group_ids],
		)
		.await?
		.iter()
		.map(|r| (r.get(0), r.get(1)))
		.collect();
	let mut members: HashMap<(Uuid, i32), Uuid> = tx
		.query(
			"SELECT action_group,group_index,event_id FROM inbox_event WHERE sender_site=$1 AND action_group=ANY($2)",
			&[&sender, &group_ids],
		)
		.await?
		.iter()
		.map(|r| ((r.get(0), r.get(1)), r.get(2)))
		.collect();
	for (index, v) in incoming.iter().enumerate() {
		if let (Some(group), Some(member), Some(count)) = (v.group, v.index, v.count)
			&& (groups.insert(group, count).is_some_and(|old| old != count) || members.insert((group, member), ids[index]).is_some_and(|old| old != ids[index]))
		{
			return gate(tx, sender, "ACTION_GROUP_EQUIVOCATION", expected).await;
		}
	}
	let mut group_bytes: HashMap<Uuid, i64> = tx
		.query(
			"SELECT action_group,sum(octet_length(payload_bytes))::bigint FROM inbox_event WHERE sender_site=$1 AND action_group=ANY($2) GROUP BY action_group",
			&[&sender, &group_ids],
		)
		.await?
		.iter()
		.map(|r| (r.get(0), r.get(1)))
		.collect();
	for index in &tail {
		let v = &incoming[*index];
		if let Some(group) = v.group {
			let size = group_bytes.entry(group).or_insert(0);
			*size += v.event.payload_bytes.len() as i64;
			if *size > wire::MAX_MESSAGE as i64 {
				return gate(tx, sender, "GROUP_BYTES_LIMIT", expected).await;
			}
		}
	}
	let seq: Vec<i64> = tail.iter().map(|i| sequences[*i]).collect();
	let event_ids: Vec<Uuid> = tail.iter().map(|i| ids[*i]).collect();
	let hashes: Vec<Vec<u8>> = tail.iter().map(|i| Sha256::digest(&incoming[*i].event.payload_bytes).to_vec()).collect();
	let raw: Vec<Vec<u8>> = tail.iter().map(|i| batch.events[*i].clone()).collect();
	let payloads: Vec<Vec<u8>> = tail.iter().map(|i| incoming[*i].event.payload_bytes.clone()).collect();
	let envelopes: Vec<Vec<u8>> = tail.iter().map(|i| incoming[*i].event.envelope_sha256.clone()).collect();
	let kinds: Vec<&str> = tail.iter().map(|i| incoming[*i].kind).collect();
	let action: Vec<Option<Uuid>> = tail.iter().map(|i| incoming[*i].group).collect();
	let indexes: Vec<Option<i32>> = tail.iter().map(|i| incoming[*i].index).collect();
	let counts: Vec<Option<i32>> = tail.iter().map(|i| incoming[*i].count).collect();
	let fact_ids: Vec<Option<&str>> = tail.iter().map(|i| incoming[*i].fact.as_ref().map(|f| f.0.as_str())).collect();
	let fact_revisions: Vec<Option<i64>> = tail.iter().map(|i| incoming[*i].fact.as_ref().map(|f| f.1)).collect();
	let schemas: Vec<i32> = tail.iter().map(|i| incoming[*i].event.schema_version as i32).collect();
	let readers: Vec<i32> = tail.iter().map(|i| incoming[*i].event.min_reader_version as i32).collect();
	tx.execute("INSERT INTO inbox_event(sender_site,epoch,sequence,event_id,payload_hash,state,canonical_bytes,payload_bytes,envelope_hash,wire_schema,min_reader,record_kind,action_group,group_index,group_count,fact_identity,fact_revision) SELECT $1,$2,t.seq,t.id,t.hash,'received',t.raw,t.payload,t.envelope,t.schema,t.reader,t.kind,t.action,t.member,t.count,t.fact,t.revision FROM unnest($3::bigint[],$4::uuid[],$5::bytea[],$6::bytea[],$7::bytea[],$8::bytea[],$9::text[],$10::uuid[],$11::int[],$12::int[],$13::text[],$14::bigint[],$15::int[],$16::int[]) AS t(seq,id,hash,raw,payload,envelope,kind,action,member,count,fact,revision,schema,reader)",&[&sender,&epoch,&seq,&event_ids,&hashes,&raw,&payloads,&envelopes,&kinds,&action,&indexes,&counts,&fact_ids,&fact_revisions,&schemas,&readers]).await?;
	let group_keys: Vec<Uuid> = groups.keys().copied().collect();
	let group_counts: Vec<i32> = group_keys.iter().map(|k| groups[k]).collect();
	tx.execute("INSERT INTO peer_config_group(producer_site,action_id,expected_count) SELECT $1,g.id,g.count FROM unnest($2::uuid[],$3::int[]) AS g(id,count) ON CONFLICT DO NOTHING",&[&sender,&group_keys,&group_counts]).await?;
	for index in &tail {
		let payload = EventPayload::decode(incoming[*index].event.payload_bytes.as_slice()).map_err(|_| StateError::Peer("STORED_PAYLOAD_INVALID"))?;
		let dependencies = match payload.record.as_ref() {
			Some(Record::HeadProjection(v)) => v.dependencies.as_slice(),
			Some(Record::SourceReadiness(v)) => v.dependencies.as_slice(),
			_ => &[],
		};
		if dependencies.len() > 256 {
			return Err(StateError::Peer("DEPENDENCY_LIMIT"));
		}
		for dependency in dependencies {
			let revision = i64::try_from(dependency.revision).map_err(|_| StateError::Peer("DEPENDENCY_REVISION"))?;
			let producer = if dependency.producer_site_id.is_empty() {
				sender
			} else {
				wire::uuid(&dependency.producer_site_id).map_err(|_| StateError::Peer("DEPENDENCY_PRODUCER"))?
			};
			tx.execute(
				"INSERT INTO peer_dependency(event_id,kind,identity,required_revision,producer_site) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
				&[&ids[*index], &dependency.kind, &dependency.identity, &revision, &producer],
			)
			.await?;
		}
	}
	let highest = incoming.iter().filter_map(|v| v.clock.as_ref()).max_by_key(|c| (c.utc_ms, c.logical_counter));
	let (utc, counter) = highest.map(|c| (c.utc_ms, c.logical_counter as i64)).unwrap_or((0, 0));
	tx.execute("UPDATE peer_state SET remote_epoch=$2,received_seq=CASE WHEN $6 THEN received_seq ELSE $3 END,mode=CASE WHEN $7 THEN mode ELSE 'connected' END,last_seen=CASE WHEN $7 THEN last_seen ELSE clock_timestamp() END,max_clock_counter=CASE WHEN max_clock_ms<$4 THEN $5 WHEN max_clock_ms=$4 THEN GREATEST(max_clock_counter,$5) ELSE max_clock_counter END,max_clock_ms=GREATEST(max_clock_ms,$4) WHERE remote_site_id=$1",&[&sender,&epoch,&(expected-1),&utc,&counter,&segmented,&permit.is_some()]).await?;
	if segmented {
		tx.execute("UPDATE hydra.peer_transport_segment SET received_through=GREATEST(received_through,$3) WHERE generation=current_setting('hydra.projection_generation')::bigint AND producer_site=$1 AND epoch=$2",&[&sender,&epoch,&(expected-1)]).await?;
	}
	let checkpoint = crate::recovery::frontier::checkpoint(&*tx, sender, epoch).await?;
	tx.execute("SELECT pg_notify('hydra_peer_inbox','')", &[]).await?;
	crate::state::commit(tx).await?;
	if let Some(clock) = highest {
		super::clock::observe(clock);
	}
	Ok(BatchResult {
		result: Some(batch_result::Result::Ack(BatchAck {
			journal_epoch: epoch.as_bytes().to_vec(),
			durable_received_through: if segmented { raw_received as u64 } else { (expected - 1) as u64 },
			applied_through: applied as u64,
			checkpoint,
		})),
	})
}
