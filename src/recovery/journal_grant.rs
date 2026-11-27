//! A journal decision pins an exact retained epoch without building a snapshot.
use super::{
	decision,
	operations::{self, Enqueue},
	peer_control,
};
use crate::{
	replication::{RecoveryControlRequest, RecoveryControlResponse, journal::Context, wire},
	state::{Result, StateError, database::Pool},
};
use serde_json::json;
use uuid::Uuid;
mod control;
pub(crate) use control::handle as control;

pub(super) async fn offer(pool: &Pool, context: Context, caller: Uuid, r: &RecoveryControlRequest) -> Result<RecoveryControlResponse> {
	if !r.request_journal
		|| r.request_snapshot
		|| r.recovery_batch.is_some()
		|| r.s3_reconciled
		|| r.complete
		|| !r.grant_id.is_empty()
		|| !r.snapshot_id.is_empty()
		|| !r.manifest_sha256.is_empty()
		|| r.recipient_generation == 0
		|| caller == context.site
		|| r.installation_id != context.installation.as_bytes()
		|| r.sender_site_id != caller.as_bytes()
		|| r.decision_generation == 0
		|| [r.decision_generation, r.journal_after_sequence, r.recipient_published_through]
			.iter()
			.chain(std::iter::once(&r.recipient_generation))
			.any(|n| *n > i64::MAX as u64)
	{
		return Err(StateError::Peer("RECOVERY_JOURNAL_OFFER_CONTRACT"));
	}
	let operation = wire::uuid(&r.recovery_operation_id).map_err(|e| StateError::Peer(e.0))?;
	let known = wire::uuid(&r.known_journal_epoch).map_err(|_| StateError::Peer("RECOVERY_JOURNAL_EPOCH"))?;
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	tx.query_one("SELECT pg_advisory_xact_lock(3829910792)", &[]).await?;
	let recipient = peer_control::recipient_epoch(&*tx, caller, &r.recipient_journal_epoch).await?;
	let publication = tx.query_one("SELECT epoch,last_sequence FROM publication_state FOR SHARE", &[]).await?;
	let epoch: Uuid = publication.get(0);
	let published: i64 = publication.get(1);
	if epoch != known {
		return Err(StateError::Peer("RECOVERY_JOURNAL_EPOCH"));
	}
	if r.journal_after_sequence > published as u64 {
		return Err(StateError::Peer("RECOVERY_JOURNAL_ROLLBACK"));
	}
	let body = json!({"peerRequest":true,"recipientJournalEpoch":recipient,"knownJournalEpoch":known,"afterSequence":r.journal_after_sequence.to_string(),"recipientPublishedThrough":r.recipient_published_through.to_string(),"recipientGeneration":r.recipient_generation.to_string()});
	let old = tx
		.query_opt("SELECT expected_generation FROM hydra.recovery_operation WHERE id=$1", &[&operation])
		.await?;
	let generation = if let Some(row) = &old {
		row.get(0)
	} else {
		tx.query_one("SELECT active_generation FROM hydra.projection_state WHERE singleton", &[])
			.await?
			.get::<_, i64>(0)
	};
	if old.is_none() {
		let previous:i64=tx.query_one("SELECT COALESCE(max(decision_generation),0) FROM hydra.recovery_operation WHERE remote_site=$1 AND kind IN ('snapshot_export','journal_export') AND request_body->>'peerRequest'='true'", &[&caller]).await?.get(0);
		if r.decision_generation <= previous as u64 {
			return Err(StateError::Peer("RECOVERY_DECISION_STALE"));
		}
	}
	operations::enqueue_in(
		&tx,
		&Enqueue {
			id: operation,
			local: context.site,
			remote: Some(caller),
			kind: "journal_export".into(),
			expected_generation: generation,
			decision_generation: r.decision_generation as i64,
			body,
		},
	)
	.await?;
	decision::check(&tx, operation, caller).await?;
	if old.is_none() {
		let floor:i64=tx.query_one("SELECT GREATEST(COALESCE((SELECT retained_floor FROM hydra.journal_floor WHERE producer_site=$1 AND epoch=$2),1),COALESCE((SELECT min(sequence) FROM published_event WHERE epoch=$2),1))::bigint", &[&context.site,&epoch]).await?.get(0);
		let after = r.journal_after_sequence as i64;
		let count: i64 = tx
			.query_one(
				"SELECT count(*) FROM published_event WHERE epoch=$1 AND sequence>$2 AND sequence<=$3 AND payload_format='protobuf_event_v1'",
				&[&epoch, &after, &published],
			)
			.await?
			.get(0);
		if after < floor - 1 || count != published - after {
			return Err(StateError::Peer("RECOVERY_RETAINED_GAP"));
		}
		let p=tx.query_one("SELECT GREATEST(p.received_seq,COALESCE(t.received_through,0))::bigint,GREATEST(p.applied_seq,COALESCE(t.applied_through,0))::bigint,p.acked_seq FROM peer_state p LEFT JOIN hydra.peer_transport_segment t ON t.producer_site=p.remote_site_id AND t.epoch=p.remote_epoch AND t.generation=current_setting('hydra.projection_generation')::bigint WHERE p.remote_site_id=$1 FOR SHARE OF p", &[&caller]).await?;
		let received: i64 = p.get(0);
		let applied: i64 = p.get(1);
		let acknowledged: i64 = p.get(2);
		if received > r.recipient_published_through as i64 || acknowledged > after {
			return Err(StateError::Peer("RECOVERY_JOURNAL_ROLLBACK"));
		}
		let grant = Uuid::new_v4();
		tx.execute("INSERT INTO hydra.journal_recovery_grant(id,operation_id,installation_id,source_site,recipient_site,decision_generation,source_epoch,recipient_epoch,after_sequence,published_through,retained_floor,recipient_received,recipient_applied,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,clock_timestamp()+interval '24 hours')", &[&grant,&operation,&context.installation,&context.site,&caller,&(r.decision_generation as i64),&epoch,&recipient,&after,&published,&floor,&received,&applied]).await?;
		tx.execute(
			"UPDATE hydra.journal_recovery_grant SET recipient_generation=$2 WHERE id=$1",
			&[&grant, &(r.recipient_generation as i64)],
		)
		.await?;
		tx.execute("UPDATE hydra.recovery_operation SET phase='complete',progress=jsonb_build_object('grantId',$2::uuid),lease_until=NULL,revision=gen_random_uuid() WHERE id=$1", &[&operation,&grant]).await?;
		tx.execute(
			"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result) VALUES($1,'peer_site',$2,'recovery.journal_offer',$3,'success')",
			&[&Uuid::new_v4(), &caller, &vec![operation]],
		)
		.await?;
	}
	let retained:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM hydra.journal_recovery_grant g WHERE g.operation_id=$1 AND g.source_epoch=$2 AND NOT g.revoked AND (g.completed OR (g.after_sequence>=COALESCE((SELECT retained_floor-1 FROM hydra.journal_floor WHERE producer_site=g.source_site AND epoch=g.source_epoch),0) AND (SELECT count(*) FROM published_event p WHERE p.epoch=g.source_epoch AND p.sequence>g.after_sequence AND p.sequence<=g.published_through AND p.payload_format='protobuf_event_v1')=g.published_through-g.after_sequence)))", &[&operation,&epoch]).await?.get(0);
	if !retained {
		return Err(StateError::Peer("RECOVERY_RETAINED_GAP"));
	}
	tx.execute(
		"UPDATE hydra.journal_recovery_grant SET expires_at=clock_timestamp()+interval '24 hours' WHERE operation_id=$1 AND NOT revoked",
		&[&operation],
	)
	.await?;
	let g=tx.query_one("SELECT id,source_epoch,published_through,retained_floor,recipient_received,recipient_applied,NOT revoked AND expires_at>clock_timestamp() FROM hydra.journal_recovery_grant WHERE operation_id=$1 FOR SHARE", &[&operation]).await?;
	if !g.get::<_, bool>(6) {
		return Err(StateError::Peer("RECOVERY_JOURNAL_GRANT_REQUIRED"));
	}
	let reply = RecoveryControlResponse {
		phase: "complete".into(),
		grant_id: g.get::<_, Uuid>(0).as_bytes().to_vec(),
		journal_epoch: g.get::<_, Uuid>(1).as_bytes().to_vec(),
		published_through: g.get::<_, i64>(2) as u64,
		oldest_retained_sequence: g.get::<_, i64>(3) as u64,
		recipient_received_through: g.get::<_, i64>(4) as u64,
		recipient_applied_through: g.get::<_, i64>(5) as u64,
		..Default::default()
	};
	tx.commit().await?;
	Ok(reply)
}
