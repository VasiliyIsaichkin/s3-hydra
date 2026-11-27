use super::{EventPayload, config, config_project, event_payload::Record, journal::Context};
use crate::state::database::Pool;
use crate::{
	security::KeyRing,
	state::{Result, StateError},
};
use prost::Message;
use std::collections::BTreeSet;
use tokio_postgres::Transaction;
use uuid::Uuid;

async fn requirement(tx: &Transaction<'_>, value: &super::CapabilityRequirement) -> Result<()> {
	let bucket = super::wire::uuid(&value.bucket_id).map_err(|_| StateError::Peer("BUCKET_ID"))?;
	if !matches!(value.reason.as_str(), "first_use" | "policy" | "data" | "history")
		|| value.required_evidence.is_empty()
		|| value.required_evidence.len() > 32
		|| value.capability.len() > 128
		|| value.operation.len() > 128
	{
		return Err(StateError::Peer("CAPABILITY_REQUIREMENT"));
	}
	// Monotone union, including facts coming from a read-only site. No echo.
	if tx
		.query_opt("SELECT id FROM virtual_bucket WHERE id=$1 FOR UPDATE", &[&bucket])
		.await?
		.is_none()
	{
		return Err(StateError::Peer("PENDING_BUCKET"));
	}
	let changed=tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,$2,$3,$4,$5,0) ON CONFLICT(bucket_id,feature,operation,reason) DO UPDATE SET required_evidence=ARRAY(SELECT DISTINCT e FROM unnest(required_capability.required_evidence||excluded.required_evidence) e ORDER BY e) WHERE NOT required_capability.required_evidence @> excluded.required_evidence",&[&bucket,&value.capability,&value.operation,&value.required_evidence,&value.reason]).await?;
	if changed > 0 {
		tx.execute(
			"UPDATE virtual_bucket SET capability_generation=capability_generation+1 WHERE id=$1",
			&[&bucket],
		)
		.await?;
		super::binding_compatibility::bucket(tx, bucket).await?;
	}
	Ok(())
}

pub(crate) async fn record(tx: &Transaction<'_>, context: Context, payload: &EventPayload, sequence: i64, epoch: Uuid) -> Result<()> {
	match payload.record.as_ref().ok_or(StateError::Peer("RECORD_MISSING"))? {
		Record::CapabilityRequirement(v) => requirement(tx, v).await,
		Record::PrimaryChange(v) => super::primary::apply(tx, v).await,
		Record::SiteRetirement(v) => super::retirement::apply(tx, v).await,
		Record::HeadResolution(v) => super::resolution::apply(tx, context, v).await,
		Record::ResolutionReceipt(v) => super::resolution::receipt(tx, context, v).await,
		Record::MultipartOwnership(v) => super::multipart_owner::apply(tx, context, v).await,
		Record::PolicyBarrier(v) => super::policy_barrier::apply(tx, context, v).await,
		_ => super::projections::apply(tx, context, payload, sequence, epoch).await,
	}
}
fn pending(error: &StateError) -> Option<&'static str> {
	match error {
		StateError::Peer("MISSING_MASTER_KEY") => Some("MISSING_MASTER_KEY"),
		StateError::Peer(reason) if reason.starts_with("PENDING_") => Some(reason),
		StateError::Query(code) if code == "23503" || code == "P0002" => Some("PENDING_DEPENDENCY"),
		_ => None,
	}
}

/// One bounded, short PG-only transaction; SKIP LOCKED permits another instance.
/// Delivery does not wait for this worker and independent dependencies may pass a gap.
pub async fn pending_batch(pool: &Pool, context: Context, keyring: &KeyRing) -> Result<usize> {
	pending_inner(pool, context, keyring, None).await
}
pub(crate) async fn recovery(pool: &Pool, context: Context, keyring: &KeyRing, remote: Uuid, permit: &crate::recovery::permit::Permit) -> Result<usize> {
	pending_inner(pool, context, keyring, Some((remote, permit))).await
}
async fn pending_inner(pool: &Pool, context: Context, keyring: &KeyRing, scope: Option<(Uuid, &crate::recovery::permit::Permit)>) -> Result<usize> {
	let mut db = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = db.transaction().await?;
	if let Some((remote, permit)) = scope {
		tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
		permit.check(&tx, context, remote).await?;
	}
	let remote = scope.map(|s| s.0);
	let peers=tx.query("SELECT p.remote_site_id,p.remote_epoch,COALESCE(t.applied_through,p.applied_seq)::bigint,GREATEST(p.received_seq,COALESCE(t.received_through,0))::bigint,p.received_seq::bigint,p.applied_seq::bigint,t.checkpoint_base FROM peer_state p LEFT JOIN hydra.peer_transport_segment t ON t.generation=current_setting('hydra.projection_generation')::bigint AND t.producer_site=p.remote_site_id AND t.epoch=p.remote_epoch WHERE (($1::uuid IS NULL AND p.mode<>'manual_rejoin_required') OR p.remote_site_id=$1) AND (p.received_seq>p.applied_seq OR t.received_through>t.applied_through) ORDER BY p.remote_site_id LIMIT 32",&[&remote]).await?;
	let mut peer = None;
	for candidate in peers {
		let sender: Uuid = candidate.get(0);
		if tx
			.query_one("SELECT hydra.try_projection_peer_lock($1)", &[&sender.to_string()])
			.await?
			.get::<_, bool>(0)
		{
			peer = Some(candidate);
			break;
		}
	}
	let Some(peer) = peer else { return Ok(0) };
	let sender: Uuid = peer.get(0);
	let epoch: Uuid = peer.get(1);
	let before: i64 = peer.get(2);
	let received: i64 = peer.get(3);
	let raw_received: i64 = peer.get(4);
	let raw_before: i64 = peer.get(5);
	let segment_base: Option<i64> = peer.get(6);
	// An originally partial raw group may already have been atomically projected
	// from the verified complete snapshot group. Record only exact hash matches.
	let proven = if segment_base.is_some() {
		tx.execute("UPDATE inbox_event e SET state='applied',pending_reason=NULL,applied_at=clock_timestamp(),lease_until=NULL WHERE e.event_id IN (SELECT e.event_id FROM inbox_event e JOIN hydra.snapshot_projection_record r ON r.event_id=e.event_id AND r.producer_site=e.sender_site AND r.epoch=e.epoch JOIN hydra.snapshot_record_index i ON i.snapshot_id=r.snapshot_id AND i.record_type=1 AND i.producer_site=r.producer_site AND i.identity=uuid_send(r.event_id) AND i.fragment=0 AND i.payload_hash=e.payload_hash WHERE r.generation=current_setting('hydra.projection_generation')::bigint AND r.state='applied' AND e.sender_site=$1 AND e.epoch=$2 AND e.state<>'applied' ORDER BY e.sequence LIMIT 100)",&[&sender,&epoch]).await? as usize
	} else {
		0
	};
	let candidates=tx.query("WITH candidates AS (SELECT event_id,sequence,(state='received') AS fresh,lease_until,octet_length(payload_bytes) AS size FROM inbox_event WHERE sender_site=$1 AND epoch=$2 AND state IN ('received','pending_dependency','pending_feature') AND (lease_until IS NULL OR lease_until<=clock_timestamp()) ORDER BY (state='received') DESC,lease_until NULLS FIRST,sequence LIMIT 100), bounded AS (SELECT event_id,sum(size) OVER(ORDER BY fresh DESC,lease_until NULLS FIRST,sequence) AS total FROM candidates) SELECT e.event_id,e.sequence::bigint,e.payload_bytes,e.action_group FROM bounded b JOIN inbox_event e ON e.event_id=b.event_id WHERE b.total<=$3 ORDER BY (e.state='received') DESC,e.lease_until NULLS FIRST,e.sequence FOR UPDATE OF e SKIP LOCKED",&[&sender,&epoch,&(super::wire::MAX_MESSAGE as i64)]).await?;
	let mut applied = proven;
	let mut quarantined = false;
	let mut handled = BTreeSet::new();
	for candidate in candidates {
		let id: Uuid = candidate.get(0);
		if handled.contains(&id) {
			continue;
		}
		let group: Option<Uuid> = candidate.get(3);
		let rows = if let Some(group) = group {
			let rows=tx.query("SELECT event_id,sequence::bigint,payload_bytes,group_count FROM inbox_event WHERE sender_site=$1 AND epoch=$2 AND action_group=$3 ORDER BY group_index FOR UPDATE",&[&sender,&epoch,&group]).await?;
			if rows.is_empty() || rows.len() != rows[0].get::<_, i32>(3) as usize {
				tx.execute(
					"UPDATE inbox_event SET pending_reason='PENDING_ACTION_GROUP',lease_until=clock_timestamp()+interval '1 second' WHERE sender_site=$1 AND action_group=$2",
					&[&sender, &group],
				)
				.await?;
				continue;
			}
			rows
		} else {
			vec![candidate]
		};
		let mut items = Vec::with_capacity(rows.len());
		for row in rows {
			let event: Uuid = row.get(0);
			handled.insert(event);
			let payload = EventPayload::decode(row.get::<_, Vec<u8>>(2).as_slice()).map_err(|_| StateError::Peer("STORED_PAYLOAD_INVALID"))?;
			// Development upgrades may have received P11 records before043. Derive
			// only the bounded candidate's lookup; original bytes/hash never change.
			if let Some((identity, revision)) = super::facts::identity(&payload)? {
				tx.execute(
					"UPDATE inbox_event SET fact_identity=$2,fact_revision=$3 WHERE event_id=$1 AND fact_identity IS NULL",
					&[&event, &identity, &revision],
				)
				.await?;
			}
			items.push((event, row.get::<_, i64>(1), payload));
		}
		tx.batch_execute("SAVEPOINT peer_apply").await?;
		let result = async {
			if group.is_some() {
				let values = items
					.iter()
					.filter_map(|(_, _, p)| {
						if let Some(Record::ConfigMutation(v)) = &p.record {
							Some(v.clone())
						} else {
							None
						}
					})
					.collect::<Vec<_>>();
				if values.len() != items.len() {
					return Err(StateError::Peer("MIXED_ACTION_GROUP"));
				}
				if values.iter().all(|v| v.control.is_some()) {
					return super::control::apply_group(&tx, context, keyring, &values).await;
				}
				if values.iter().any(|v| v.control.is_some()) {
					return Err(StateError::Peer("MIXED_ACTION_GROUP"));
				}
				tx.query_one("SELECT hydra.management_guard()", &[]).await?;
				let mut entities = BTreeSet::new();
				for (_, _, payload) in &items {
					let Some(Record::ConfigMutation(value)) = &payload.record else {
						return Err(StateError::Peer("MIXED_ACTION_GROUP"));
					};
					if value.control.is_some() {
						super::control::ready(&tx, value).await?;
					}
					entities.insert(config::apply_field(&tx, context, keyring, value).await?);
				}
				let mut entities = entities.into_iter().collect::<Vec<_>>();
				entities.sort_by_key(|(kind, _)| config_project::order(kind));
				let bindings = entities.iter().filter_map(|(kind, id)| (kind == "bindings").then_some(*id)).collect::<Vec<_>>();
				let mut prepared = false;
				for (kind, id) in entities {
					if kind == "bindings" && !prepared {
						config_project::prepare_bindings(&tx, &bindings).await?;
						prepared = true;
					}
					config_project::project(&tx, context, keyring, &kind, id, false).await?;
				}
				config_project::check_bindings(&tx, &bindings).await?;
				if tx
					.query_one(
						"SELECT EXISTS(SELECT 1 FROM ui_user) AND NOT EXISTS(SELECT 1 FROM ui_user WHERE role='full_access' AND state='active' AND NOT deleted)",
						&[],
					)
					.await?
					.get::<_, bool>(0)
				{
					return Err(StateError::Peer("LAST_ADMIN_INVARIANT"));
				}
				if let Some((
					_,
					_,
					EventPayload {
						record: Some(Record::ConfigMutation(value)),
					},
				)) = items.first()
					&& value.control.is_some()
				{
					super::control::advance(&tx, value).await?;
				}
			} else {
				for (_, seq, payload) in &items {
					record(&tx, context, payload, *seq, epoch).await?;
				}
			}
			Ok::<_, StateError>(())
		}
		.await;
		let ids: Vec<Uuid> = items.iter().map(|v| v.0).collect();
		match result {
			Ok(()) => {
				tx.batch_execute("RELEASE SAVEPOINT peer_apply").await?;
				tx.execute(
					"UPDATE inbox_event SET state='applied',pending_reason=NULL,applied_at=clock_timestamp(),lease_until=NULL WHERE event_id=ANY($1)",
					&[&ids],
				)
				.await?;
				if let Some(group) = group {
					tx.execute(
						"UPDATE peer_config_group SET state=CASE WHEN EXISTS(SELECT 1 FROM control_action WHERE producer_site=$1 AND action_id=$2 AND state='blocked') THEN 'blocked' ELSE 'applied' END WHERE producer_site=$1 AND action_id=$2",
						&[&sender, &group],
					)
					.await?;
				}
				applied += ids.len();
			}
			Err(error) => {
				tx.batch_execute("ROLLBACK TO SAVEPOINT peer_apply; RELEASE SAVEPOINT peer_apply").await?;
				let (state, reason) = if let Some(reason) = pending(&error) {
					("pending_dependency", reason)
				} else {
					("quarantined", "PROJECTION_REJECTED")
				};
				tx.execute(
					"UPDATE inbox_event SET state=$2,pending_reason=$3,lease_until=clock_timestamp()+interval '1 second' WHERE event_id=ANY($1)",
					&[&ids, &state, &reason],
				)
				.await?;
				if state == "quarantined" {
					eprintln!("peer_projection_quarantined: {error}");
					quarantined = true;
					tx.execute(
						"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason=$2,gate_revision=gate_revision+1 WHERE remote_site_id=$1",
						&[&sender, &reason],
					)
					.await?;
					break;
				}
			}
		}
	}
	let first: Option<i64> = tx
		.query_one(
			"SELECT min(sequence)::bigint FROM inbox_event WHERE sender_site=$1 AND epoch=$2 AND sequence>$3 AND state<>'applied'",
			&[&sender, &epoch, &before],
		)
		.await?
		.get(0);
	let through = first.map_or(received, |n| n - 1);
	let through = if segment_base.is_some() {
		let pending:Option<i64>=tx.query_one("SELECT min(sequence) FROM hydra.snapshot_projection_record WHERE generation=current_setting('hydra.projection_generation')::bigint AND producer_site=$1 AND epoch=$2 AND sequence>0 AND state<>'applied'",&[&sender,&epoch]).await?.get(0);
		pending.map_or(through, |n| through.min(n - 1))
	} else {
		through
	};
	let raw_through = if segment_base.is_some() {
		let first: Option<i64> = tx
			.query_one(
				"SELECT min(sequence) FROM inbox_event WHERE sender_site=$1 AND epoch=$2 AND sequence>$3 AND sequence<=$4 AND state<>'applied'",
				&[&sender, &epoch, &raw_before, &raw_received],
			)
			.await?
			.get(0);
		first.map_or(raw_received, |n| n - 1)
	} else {
		through
	};
	let mode: String = tx
		.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1 FOR UPDATE", &[&sender])
		.await?
		.get(0);
	if mode == "manual_rejoin_required" && !quarantined && scope.is_none() {
		return Err(StateError::Peer("MANUAL_REJOIN_REQUIRED"));
	}
	tx.execute(
		"UPDATE peer_state SET applied_seq=GREATEST(applied_seq,$2) WHERE remote_site_id=$1",
		&[&sender, &raw_through],
	)
	.await?;
	if segment_base.is_some() {
		tx.execute("UPDATE hydra.peer_transport_segment SET applied_through=GREATEST(applied_through,$3) WHERE generation=current_setting('hydra.projection_generation')::bigint AND producer_site=$1 AND epoch=$2",&[&sender,&epoch,&through]).await?;
	}
	crate::state::commit(tx).await?;
	Ok(applied)
}
