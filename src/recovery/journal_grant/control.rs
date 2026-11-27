use crate::{
	recovery::{decision, peer_control, permit::Permit},
	replication::{self as p, journal::Context, wire},
	security::KeyRing,
	state::{Result, StateError, database::Pool},
};
use prost::Message;
use std::time::Duration;
use uuid::Uuid;

pub(crate) async fn handle(
	pool: &Pool,
	context: Context,
	caller: Uuid,
	r: &p::RecoveryControlRequest,
	absence: Duration,
	keyring: &KeyRing,
) -> Result<p::RecoveryControlResponse> {
	if r.request_snapshot
		|| r.request_journal
		|| !r.snapshot_id.is_empty()
		|| !r.manifest_sha256.is_empty()
		|| r.journal_after_sequence != 0
		|| r.recipient_published_through != 0
		|| r.installation_id != context.installation.as_bytes()
		|| r.sender_site_id != caller.as_bytes()
		|| r.decision_generation == 0
		|| r.recipient_generation == 0
		|| [r.decision_generation, r.recipient_generation].iter().any(|n| *n > i64::MAX as u64)
		|| r.complete && !r.s3_reconciled
	{
		return Err(StateError::Peer("RECOVERY_JOURNAL_CONTROL_CONTRACT"));
	}
	let id = |b: &[u8]| wire::uuid(b).map_err(|e| StateError::Peer(e.0));
	let grant = id(&r.grant_id)?;
	let operation = id(&r.recovery_operation_id)?;
	let epoch = id(&r.known_journal_epoch)?;
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	let recipient = peer_control::recipient_epoch(&*tx, caller, &r.recipient_journal_epoch).await?;
	decision::check(&tx, operation, caller).await?;
	let known=tx.query_opt("SELECT g.id FROM hydra.journal_recovery_grant g JOIN publication_state p ON p.epoch=g.source_epoch WHERE g.id=$1 AND g.operation_id=$2 AND g.installation_id=$3 AND g.source_site=$4 AND g.recipient_site=$5 AND g.source_epoch=$6 AND g.recipient_epoch=$7 AND g.decision_generation=$8 AND g.recipient_generation=$9 AND NOT g.revoked AND (g.expires_at>clock_timestamp() OR ($10 AND g.completed AND g.checkpoint_durable)) FOR UPDATE OF g", &[&grant,&operation,&context.installation,&context.site,&caller,&epoch,&recipient,&(r.decision_generation as i64),&(r.recipient_generation as i64),&r.complete]).await?;
	if known.is_none() {
		return Err(StateError::Peer("RECOVERY_JOURNAL_GRANT_REQUIRED"));
	}
	if let Some(batch) = &r.recovery_batch {
		if r.s3_reconciled || r.complete || batch.events.len() > wire::MAX_EVENTS || batch.encoded_len() > wire::MAX_MESSAGE {
			return Err(StateError::Peer("RECOVERY_JOURNAL_CONTROL_CONTRACT"));
		}
		if let Err(error) = peer_control::check_batch_epoch(batch, recipient) {
			if matches!(error, StateError::Peer("RECOVERY_RECIPIENT_EPOCH_MISMATCH")) {
				peer_control::reject_epoch(&tx, operation, caller).await?;
				tx.commit().await?;
			}
			return Err(error);
		}
		tx.commit().await?;
		drop(db);
		let permit = Permit { operation, grant };
		let result = p::receive::recovery(pool, context, caller, batch, absence, &permit).await?;
		if matches!(result.result, Some(p::batch_result::Result::Ack(_))) {
			p::apply::recovery(pool, context, keyring, caller, &permit).await?;
		}
		return Ok(p::RecoveryControlResponse {
			batch_result: Some(result),
			phase: "catchup".into(),
			..Default::default()
		});
	}
	if !r.s3_reconciled {
		return Err(StateError::Peer("RECOVERY_RECONCILIATION_REQUIRED"));
	}
	let completed: bool = tx
		.query_one(
			"UPDATE hydra.journal_recovery_grant SET checkpoint_durable=true,completed=completed OR $2 WHERE id=$1 RETURNING completed",
			&[&grant, &r.complete],
		)
		.await?
		.get(0);
	if r.complete {
		tx.execute(
			"UPDATE peer_state SET mode='connected',gate_reason=NULL,last_seen=clock_timestamp() WHERE remote_site_id=$1",
			&[&caller],
		)
		.await?;
	}
	tx.commit().await?;
	Ok(p::RecoveryControlResponse {
		checkpoint_durable: true,
		completed,
		..Default::default()
	})
}
