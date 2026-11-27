//! Delete only transport duplicates; the complete semantic base stays pinned.
use crate::{
	replication::journal::Context,
	state::{Result, StateError, database::Pool},
};
use uuid::Uuid;
mod inbox;
pub struct Outcome {
	pub deleted_outbox: u64,
	pub deleted_inbox: u64,
	pub deleted_bytes: u64,
	pub retained_floor: u64,
	pub pinned: bool,
}
pub async fn run(pool: &Pool, context: Context, limit: usize) -> Result<Outcome> {
	run_with_retention(pool, context, limit, std::time::Duration::from_secs(14 * 86400)).await
}
pub async fn run_with_retention(pool: &Pool, context: Context, limit: usize, age: std::time::Duration) -> Result<Outcome> {
	run_inner(pool, context, limit, age, None).await
}
pub(super) async fn run_for_operation(
	pool: &Pool,
	context: Context,
	limit: usize,
	age: std::time::Duration,
	lease: &super::operations::Lease,
) -> Result<Outcome> {
	run_inner(pool, context, limit, age, Some(lease)).await
}
async fn run_inner(pool: &Pool, context: Context, limit: usize, age: std::time::Duration, lease: Option<&super::operations::Lease>) -> Result<Outcome> {
	if limit == 0 || limit > 100 || age.as_secs() < 14 * 86400 || age.as_secs() > i64::MAX as u64 {
		return Err(StateError::Configuration);
	}
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	tx.query_one("SELECT pg_advisory_xact_lock(3829910791)", &[]).await?;
	let epoch: Uuid = tx
		.query_one("SELECT epoch FROM publication_state WHERE singleton FOR UPDATE", &[])
		.await?
		.get(0);
	let floor: i64 = tx
		.query_opt(
			"SELECT retained_floor FROM hydra.journal_floor WHERE producer_site=$1 AND epoch=$2 FOR UPDATE",
			&[&context.site, &epoch],
		)
		.await?
		.map_or(1, |r| r.get(0));
	let pinned:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM hydra.snapshot_manifest WHERE lifecycle='building') OR EXISTS(SELECT 1 FROM hydra.projection_generation WHERE state IN ('building','verified')) OR EXISTS(SELECT 1 FROM mutation_attempt WHERE request_phase IN ('create_dispatched','staging','publish_armed','publish_dispatched','native_completed')) OR EXISTS(SELECT 1 FROM multipart_upload WHERE state NOT IN ('completed','aborted')) OR EXISTS(SELECT 1 FROM repair_job WHERE state<>'complete') OR EXISTS(SELECT 1 FROM native_policy_attempt WHERE state IN ('dispatched','unknown')) OR EXISTS(SELECT 1 FROM hydra.native_response_receipt WHERE restored_generation IS NULL)",&[]).await?.get(0);
	let auxiliary_pinned:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM hydra.native_aux_attempt a LEFT JOIN hydra.native_aux_receipt r USING(kind,subject_id,source_id,ordinal) WHERE r.subject_id IS NULL OR r.restored_generation IS DISTINCT FROM (SELECT active_generation FROM hydra.projection_state))", &[]).await?.get(0);
	if pinned || auxiliary_pinned {
		return finish(
			tx,
			Outcome {
				deleted_outbox: 0,
				deleted_inbox: 0,
				deleted_bytes: 0,
				retained_floor: floor as u64,
				pinned: true,
			},
			lease,
		)
		.await;
	}
	let rows=tx.query("SELECT p.sequence,p.event_id,p.envelope_hash,p.payload_hash,(o.event_clock).utc_ms,(o.event_clock).logical_counter, p.published_at<=clock_timestamp()-($3::bigint*interval '1 second') AND o.created_at<=clock_timestamp()-($3::bigint*interval '1 second') AS old, EXISTS(SELECT 1 FROM hydra.snapshot_record_index i JOIN hydra.snapshot_pin pin ON pin.snapshot_id=i.snapshot_id JOIN hydra.snapshot_manifest m ON m.id=i.snapshot_id WHERE pin.kind='semantic_base' AND m.lifecycle='complete' AND i.record_type=1 AND i.producer_site=$1 AND i.journal_epoch=$2 AND i.sequence=p.sequence AND i.identity=uuid_send(p.event_id) AND i.payload_hash=o.payload_hash) AS covered, NOT EXISTS(SELECT 1 FROM hydra.delivery_applied_through($1,$2) proof WHERE proof.applied_through<p.sequence) AS applied,sha256(p.canonical_bytes),(octet_length(p.canonical_bytes)+octet_length(o.payload))::bigint FROM published_event p JOIN outbox_event o USING(event_id) WHERE p.epoch=$2 AND p.sequence>=$4 AND p.payload_format='protobuf_event_v1' ORDER BY p.sequence LIMIT $5 FOR UPDATE OF p,o",&[&context.site,&epoch,&(age.as_secs() as i64),&floor,&(limit as i64)]).await?;
	let mut next = floor;
	let mut bytes = 0u64;
	let journal_pin: Option<i64> = tx.query_one("SELECT min(after_sequence+1) FROM hydra.journal_recovery_grant WHERE source_site=$1 AND source_epoch=$2 AND published_through>after_sequence AND NOT completed AND NOT revoked", &[&context.site,&epoch]).await?.get(0);
	let mut replay_pinned = false;
	let mut ids = Vec::new();
	let mut clock = (0i64, 0i64);
	for row in rows {
		let sequence: i64 = row.get(0);
		if journal_pin.is_some_and(|first| sequence >= first) {
			replay_pinned = true;
			break;
		}
		if sequence != next || !row.get::<_, bool>(6) || !row.get::<_, bool>(7) || !row.get::<_, bool>(8) {
			break;
		}
		let event: Uuid = row.get(1);
		let envelope: Vec<u8> = row.get(2);
		let payload: Vec<u8> = row.get(3);
		tx.execute("INSERT INTO hydra.compact_event_identity(producer_site,epoch,sequence,event_id,envelope_hash,payload_hash,canonical_hash) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING",&[&context.site,&epoch,&sequence,&event,&envelope,&payload,&row.get::<_,Vec<u8>>(9)]).await?;
		let same: bool = tx
			.query_one(
				"SELECT event_id=$4 AND envelope_hash=$5 AND payload_hash=$6 FROM hydra.compact_event_identity WHERE producer_site=$1 AND epoch=$2 AND sequence=$3",
				&[&context.site, &epoch, &sequence, &event, &envelope, &payload],
			)
			.await?
			.get(0);
		if !same {
			return Err(StateError::Peer("COMPACT_IDENTITY_CONFLICT"));
		}
		clock = clock.max((row.get(4), row.get(5)));
		bytes = bytes
			.checked_add(u64::try_from(row.get::<_, i64>(10)).map_err(|_| StateError::Configuration)?)
			.ok_or(StateError::Configuration)?;
		ids.push(event);
		next = next.checked_add(1).ok_or(StateError::Configuration)?;
	}
	if !ids.is_empty() {
		tx.execute("INSERT INTO hydra.journal_floor(producer_site,epoch,retained_floor,clock_ms,clock_counter) VALUES($1,$2,$3,$4,$5) ON CONFLICT(producer_site,epoch) DO UPDATE SET retained_floor=GREATEST(journal_floor.retained_floor,excluded.retained_floor),clock_counter=CASE WHEN (journal_floor.clock_ms,journal_floor.clock_counter)<(excluded.clock_ms,excluded.clock_counter) THEN excluded.clock_counter ELSE journal_floor.clock_counter END,clock_ms=GREATEST(journal_floor.clock_ms,excluded.clock_ms),changed_at=clock_timestamp()",&[&context.site,&epoch,&next,&clock.0,&clock.1]).await?;
		tx.execute("DELETE FROM published_event WHERE epoch=$1 AND event_id=ANY($2)", &[&epoch, &ids])
			.await?;
		tx.execute(
			"DELETE FROM outbox_event WHERE event_id=ANY($1) AND payload_format='protobuf_event_v1'",
			&[&ids],
		)
		.await?;
	}
	let (deleted_inbox, inbox_bytes) = inbox::prune(&tx, limit as i64, age.as_secs() as i64).await?;
	finish(
		tx,
		Outcome {
			deleted_outbox: ids.len() as u64,
			deleted_inbox,
			deleted_bytes: bytes.checked_add(inbox_bytes).ok_or(StateError::Configuration)?,
			retained_floor: next as u64,
			pinned: replay_pinned,
		},
		lease,
	)
	.await
}

async fn finish(tx: deadpool_postgres::Transaction<'_>, outcome: Outcome, lease: Option<&super::operations::Lease>) -> Result<Outcome> {
	if let Some(lease) = lease {
		let row=tx.query_opt("SELECT progress FROM hydra.recovery_operation WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND kind='compaction' AND phase NOT IN ('complete','failed') FOR UPDATE", &[&lease.id,&lease.worker,&lease.token]).await?.ok_or(StateError::StaleLease)?;
		let mut progress: serde_json::Value = row.get(0);
		for (name, delta) in [
			("completedCount", outcome.deleted_outbox + outcome.deleted_inbox),
			("completedBytes", outcome.deleted_bytes),
		] {
			let old = match progress.get(name) {
				None => 0,
				Some(v) => v.as_str().and_then(|s| s.parse::<u64>().ok()).ok_or(StateError::Configuration)?,
			};
			progress[name] = serde_json::json!(
				old.checked_add(delta)
					.filter(|n| *n <= i64::MAX as u64)
					.ok_or(StateError::Configuration)?
					.to_string()
			);
		}
		progress["retainedFloor"] = serde_json::json!(outcome.retained_floor.to_string());
		progress["pinned"] = serde_json::json!(outcome.pinned);
		let phase = if outcome.pinned {
			"blocked"
		} else if outcome.deleted_outbox + outcome.deleted_inbox > 0 {
			"prepare"
		} else {
			"complete"
		};
		let error = outcome.pinned.then_some("RECOVERY_COMPACTION_PINNED");
		tx.execute("UPDATE hydra.recovery_operation SET phase=$2,progress=$3,safe_error=$4,owner_instance=NULL,lease_until=NULL,next_attempt_at=clock_timestamp()+CASE WHEN $2='blocked' THEN interval '30 seconds' ELSE interval '0 seconds' END,revision=gen_random_uuid(),updated_at=clock_timestamp() WHERE id=$1", &[&lease.id,&phase,&progress,&error]).await?;
	}
	tx.commit().await?;
	Ok(outcome)
}
