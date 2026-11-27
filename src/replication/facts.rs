use super::{
	Clock, EventPayload,
	event_payload::Record,
	journal::{self, Context},
};
use crate::state::{Result, StateError};
use prost::Message;
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

/// Small indexed identity derived from the original typed payload, never a second catalog.
pub fn identity(payload: &EventPayload) -> Result<Option<(String, i64)>> {
	let Some(record) = payload.record.as_ref() else {
		return Ok(None);
	};
	let one = |value: &[u8]| super::wire::uuid(value).map(|v| v.to_string()).map_err(|_| StateError::Peer("FACT_ID"));
	let (identity, revision) = match record {
		Record::CatalogReady(v) => (one(&v.bucket_id)?, v.fact_revision),
		_ => return Ok(None),
	};
	Ok(Some((
		identity,
		i64::try_from(revision).ok().filter(|r| *r > 0).ok_or(StateError::Peer("FACT_REVISION"))?,
	)))
}

fn stamp(record: &mut Record, revision: u64, clock: Option<Clock>) {
	match record {
		Record::ObjectCommit(v) => {
			v.fact_revision = revision;
			v.commit_clock = clock;
		}
		Record::ObservedChange(v) => {
			if let Some(change) = v.change.as_mut() {
				change.fact_revision = revision;
				change.commit_clock = clock;
			}
		}
		Record::ReplicaUpdate(v) => {
			v.generation = revision;
			v.clock = clock;
		}
		Record::SourceReadiness(v) => {
			v.fact_revision = revision;
			v.clock = clock;
		}
		Record::CapabilityEvidence(v) => {
			v.fact_revision = revision;
			v.clock = clock;
		}
		Record::BindingState(v) => {
			v.fact_revision = revision;
			v.clock = clock;
		}
		Record::CatalogReady(v) => {
			v.fact_revision = revision;
			v.clock = clock;
		}
		Record::HeadProjection(v) => {
			v.fact_revision = revision;
			v.clock = clock;
		}
		Record::VersionProjection(v) => {
			v.fact_revision = revision;
			v.clock = clock;
		}
		Record::NativeAlias(v) => {
			v.fact_revision = revision;
			v.clock = clock;
		}
		Record::MultipartSession(v) => {
			v.fact_revision = revision;
			v.state_clock = clock;
		}
		Record::MultipartPart(v) => {
			v.fact_revision = revision;
			v.commit_clock = clock;
		}
		Record::MultipartSource(v) => {
			v.fact_revision = revision;
			v.state_clock = clock;
		}
		_ => {}
	}
}
pub async fn emit(tx: &Transaction<'_>, context: Context, kind: &str, identity: &str, record: Record, producer: Uuid) -> Result<u64> {
	emit_inner(tx, context, kind, identity, record, producer, None).await
}
pub(crate) async fn historical(
	tx: &Transaction<'_>,
	context: Context,
	kind: &str,
	identity: &str,
	record: Record,
	producer: Uuid,
	clock: Clock,
) -> Result<u64> {
	emit_inner(tx, context, kind, identity, record, producer, Some(clock)).await
}
async fn emit_inner(
	tx: &Transaction<'_>,
	context: Context,
	kind: &str,
	identity: &str,
	mut record: Record,
	producer: Uuid,
	historical: Option<Clock>,
) -> Result<u64> {
	stamp(&mut record, 0, None);
	let canonical = EventPayload { record: Some(record.clone()) }.encode_to_vec();
	let hash = Sha256::digest(&canonical).to_vec();
	let old = tx
		.query_opt(
			"SELECT revision::bigint,payload_hash::bytea,(clock).utc_ms,(clock).logical_counter FROM local_projection_fact WHERE kind=$1 AND identity=$2 FOR UPDATE",
			&[&kind, &identity],
		)
		.await?;
	if let Some(old) = old.as_ref() {
		super::clock::observe(&Clock {
			utc_ms: old.get(2),
			logical_counter: old.get::<_, i64>(3) as u64,
			site_id: context.site.as_bytes().to_vec(),
			action_id: producer.as_bytes().to_vec(),
		});
		if old.get::<_, Vec<u8>>(1) == hash {
			return Ok(old.get::<_, i64>(0) as u64);
		}
	}
	let first = old.is_none();
	let revision = old.map_or(0, |r| r.get::<_, i64>(0)).checked_add(1).ok_or(StateError::Conflict)?;
	let (action, clock) = if let Some(clock) = historical.filter(|_| first) {
		let (_, _, site, action) = super::config::clock_tuple(&clock)?;
		if site != context.site {
			return Err(StateError::Peer("PEER_BOOTSTRAP_FOREIGN_CLOCK"));
		}
		super::clock::observe(&clock);
		(action, clock)
	} else {
		let action = Uuid::new_v4();
		(action, super::clock::next(context.site, action, None).map_err(|_| StateError::Conflict)?)
	};
	tx.execute("INSERT INTO local_projection_fact(kind,identity,revision,payload_hash,clock) VALUES($1,$2,$3,$4,ROW($5::bigint,$6::bigint,$7,$8)::action_clock) ON CONFLICT(kind,identity) DO UPDATE SET revision=excluded.revision,payload_hash=excluded.payload_hash,clock=excluded.clock",&[&kind,&identity,&revision,&hash,&clock.utc_ms,&(clock.logical_counter as i64),&context.site,&action]).await?;
	stamp(&mut record, revision as u64, Some(clock.clone()));
	let payload = EventPayload { record: Some(record) };
	journal::append(tx, context, Uuid::new_v4(), producer, super::receive::kind(&payload), &payload, &clock, None).await?;
	Ok(revision as u64)
}
/// Projection revision is independent of publication sequence and source lease.
pub async fn newer(tx: &Transaction<'_>, producer: Uuid, kind: &str, identity: &str, revision: u64, payload: &EventPayload) -> Result<bool> {
	advance(tx, producer, kind, identity, revision, payload, true).await
}

pub async fn received(tx: &Transaction<'_>, producer: Uuid, kind: &str, identity: &str, revision: u64, payload: &EventPayload) -> Result<bool> {
	advance(tx, producer, kind, identity, revision, payload, false).await
}

pub async fn received_for_site(
	tx: &Transaction<'_>,
	context: Context,
	producer: Uuid,
	kind: &str,
	identity: &str,
	revision: u64,
	payload: &EventPayload,
) -> Result<bool> {
	let accepted = received(tx, producer, kind, identity, revision, payload).await?;
	if !accepted || producer != context.site {
		return Ok(accepted);
	}
	// A donor may return older facts authored here. Preserve the local tip,
	// while retaining the received historical fact in the transaction above.
	if let Some(local) = tx
		.query_opt(
			"SELECT revision,payload_hash FROM local_projection_fact WHERE kind=$1 AND identity=$2 AND (clock).site_id=$3",
			&[&kind, &identity, &producer],
		)
		.await?
	{
		let current: i64 = local.get(0);
		let revision = i64::try_from(revision).map_err(|_| StateError::Peer("FACT_REVISION"))?;
		if current > revision {
			return Ok(false);
		}
		if current == revision {
			let mut canonical = payload.clone();
			if let Some(record) = canonical.record.as_mut() {
				stamp(record, 0, None);
			}
			if local.get::<_, Vec<u8>>(1) != Sha256::digest(canonical.encode_to_vec()).to_vec() {
				return Err(StateError::Peer("FACT_REVISION_EQUIVOCATION"));
			}
			return Ok(false);
		}
	}
	Ok(true)
}

async fn advance(
	tx: &Transaction<'_>,
	producer: Uuid,
	kind: &str,
	identity: &str,
	revision: u64,
	payload: &EventPayload,
	require_effective: bool,
) -> Result<bool> {
	let revision = i64::try_from(revision).ok().filter(|v| *v > 0).ok_or(StateError::Peer("FACT_REVISION"))?;
	let bytes = payload.encode_to_vec();
	let hash = Sha256::digest(&bytes).to_vec();
	let clock = super::receive::event_clock(payload).ok_or(StateError::Peer("CLOCK_MISSING"))?;
	let (utc, counter, site, action) = super::config::clock_tuple(clock)?;
	if site != producer {
		return Err(StateError::Peer("PRODUCER_CLOCK_MISMATCH"));
	}
	tx.query_one("SELECT hydra.lock_projection_fact($1)", &[&format!("{kind}:{identity}")]).await?;
	let old = tx
		.query_opt(
			"SELECT revision::bigint,payload_hash::bytea FROM applied_projection_fact WHERE producer_site=$1 AND kind=$2 AND identity=$3 FOR UPDATE",
			&[&producer, &kind, &identity],
		)
		.await?;
	if let Some(old) = old {
		let current: i64 = old.get(0);
		if current > revision {
			return Ok(false);
		}
		if current == revision {
			if old.get::<_, Vec<u8>>(1) != hash {
				return Err(StateError::Peer("FACT_REVISION_EQUIVOCATION"));
			}
			return Ok(false);
		}
	}
	tx.execute("INSERT INTO applied_projection_fact(producer_site,kind,identity,revision,payload_hash,event_clock,payload_bytes) VALUES($1,$2,$3,$4,$5,ROW($6::bigint,$7::bigint,$1,$8)::action_clock,$9) ON CONFLICT(producer_site,kind,identity) DO UPDATE SET revision=excluded.revision,payload_hash=excluded.payload_hash,event_clock=excluded.event_clock,payload_bytes=excluded.payload_bytes",&[&producer,&kind,&identity,&revision,&hash,&utc,&counter,&action,&bytes]).await?;
	if !require_effective {
		return Ok(true);
	}
	let local_is_newer: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM local_projection_fact WHERE kind=$1 AND identity=$2 AND clock>ROW($3::bigint,$4::bigint,$5,$6)::action_clock)",
			&[&kind, &identity, &utc, &counter, &producer, &action],
		)
		.await?
		.get(0);
	if local_is_newer {
		return Ok(false);
	}
	Ok(tx.execute("INSERT INTO effective_projection_fact(kind,identity,producer_site,revision,event_clock) VALUES($1,$2,$3,$4,ROW($5::bigint,$6::bigint,$3,$7)::action_clock) ON CONFLICT(kind,identity) DO UPDATE SET producer_site=excluded.producer_site,revision=excluded.revision,event_clock=excluded.event_clock WHERE effective_projection_fact.event_clock<excluded.event_clock",&[&kind,&identity,&producer,&revision,&utc,&counter,&action]).await?==1)
}
