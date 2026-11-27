use super::operations::{self, Enqueue};
use crate::{
	replication::{RecoveryControlRequest, RecoveryControlResponse, journal::Context, wire},
	state::{Result, StateError, database::Pool},
};
use prost::Message;
use uuid::Uuid;

pub(super) fn check_batch_epoch(batch: &crate::replication::EventBatch, recipient: Uuid) -> Result<()> {
	if batch.events.len() > wire::MAX_EVENTS || batch.encoded_len() > wire::MAX_MESSAGE {
		return Err(StateError::Peer("RECOVERY_BATCH_CONTRACT"));
	}
	for raw in &batch.events {
		let event = crate::replication::JournalEvent::decode(raw.as_slice()).map_err(|_| StateError::Peer("RECOVERY_JOURNAL_FORMAT"))?;
		if event.journal_epoch != recipient.as_bytes() {
			return Err(StateError::Peer("RECOVERY_RECIPIENT_EPOCH_MISMATCH"));
		}
	}
	Ok(())
}

pub(super) async fn reject_epoch(tx: &tokio_postgres::Transaction<'_>, operation: Uuid, caller: Uuid) -> Result<()> {
	super::decision::check(tx, operation, caller).await?;
	tx.execute(
		"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='RECOVERY_RECIPIENT_EPOCH_MISMATCH',gate_revision=gate_revision+1 WHERE remote_site_id=$1",
		&[&caller],
	)
	.await?;
	Ok(())
}

pub(super) async fn recipient_epoch<C: tokio_postgres::GenericClient + Sync>(db: &C, caller: Uuid, bytes: &[u8]) -> Result<Uuid> {
	let epoch = wire::uuid(bytes).map_err(|_| StateError::Peer("RECOVERY_RECIPIENT_EPOCH_REQUIRED"))?;
	let row = db
		.query_opt(
			"SELECT p.remote_epoch FROM peer_state p JOIN site s ON s.id=p.remote_site_id WHERE p.remote_site_id=$1 AND NOT s.deleted",
			&[&caller],
		)
		.await?
		.ok_or(StateError::Peer("RECOVERY_PEER_RETIRED"))?;
	if row.get::<_, Option<Uuid>>(0).is_some_and(|known| known != epoch) {
		return Err(StateError::Peer("RECOVERY_REPLACEMENT_REQUIRED"));
	}
	Ok(epoch)
}

/// The same-installation mTLS caller represents its durable operator decision.
/// Polling is scoped to that caller and never reconstructs a completed export.
pub async fn offer(pool: &Pool, context: Context, caller: Uuid, r: &RecoveryControlRequest) -> Result<RecoveryControlResponse> {
	if r.request_journal {
		return super::journal_grant::offer(pool, context, caller, r).await;
	}
	if r.installation_id != context.installation.as_bytes()
		|| r.sender_site_id != caller.as_bytes()
		|| caller == context.site
		|| !r.request_snapshot
		|| r.recovery_batch.is_some()
		|| r.decision_generation == 0
		|| r.decision_generation > i64::MAX as u64
		|| !r.grant_id.is_empty()
		|| !r.snapshot_id.is_empty()
		|| !r.manifest_sha256.is_empty()
		|| r.recipient_generation != 0
		|| r.s3_reconciled
		|| r.complete
	{
		return Err(StateError::Peer("RECOVERY_OFFER_CONTRACT"));
	}
	let operation = wire::uuid(&r.recovery_operation_id).map_err(|e| StateError::Peer(e.0))?;
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	tx.query_one("SELECT pg_advisory_xact_lock(3829910792)", &[]).await?;
	let epoch = recipient_epoch(&*tx, caller, &r.recipient_journal_epoch).await?;
	let old = tx
		.query_opt("SELECT expected_generation FROM hydra.recovery_operation WHERE id=$1", &[&operation])
		.await?;
	let generation = match &old {
		Some(row) => row.get(0),
		None => tx
			.query_one("SELECT active_generation FROM hydra.projection_state WHERE singleton", &[])
			.await?
			.get(0),
	};
	operations::enqueue_in(
		&tx,
		&Enqueue {
			id: operation,
			local: context.site,
			remote: Some(caller),
			kind: "snapshot_export".into(),
			expected_generation: generation,
			decision_generation: r.decision_generation as i64,
			body: serde_json::json!({"peerRequest":true,"requesterSiteId":caller,"recipientJournalEpoch":epoch}),
		},
	)
	.await?;
	if old.is_none() {
		tx.execute(
			"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result) VALUES($1,'peer_site',$2,'recovery.snapshot_offer',$3,'success')",
			&[&Uuid::new_v4(), &caller, &vec![operation]],
		)
		.await?;
	}
	let row = tx
		.query_one("SELECT phase,progress,safe_error FROM hydra.recovery_operation WHERE id=$1", &[&operation])
		.await?;
	let phase: String = row.get(0);
	let progress: serde_json::Value = row.get(1);
	let mut response = RecoveryControlResponse {
		phase,
		code: row.get::<_, Option<String>>(2).unwrap_or_default(),
		..Default::default()
	};
	if response.phase == "complete" {
		super::decision::check(&tx, operation, caller).await?;
		let parse = |name: &str| {
			progress[name]
				.as_str()
				.and_then(|v| Uuid::parse_str(v).ok())
				.ok_or(StateError::Peer("RECOVERY_OFFER_RECEIPT"))
		};
		let snapshot = parse("snapshotId")?;
		let grant = super::snapshot::grant::issue_in(&tx, context, snapshot, operation, caller, r.decision_generation as i64).await?;
		if grant != parse("grantId")? {
			return Err(StateError::Peer("RECOVERY_OFFER_RECEIPT"));
		}
		response.snapshot_id = snapshot.as_bytes().to_vec();
		response.grant_id = grant.as_bytes().to_vec();
	}
	tx.commit().await?;
	Ok(response)
}

pub async fn push(
	pool: &Pool,
	context: Context,
	caller: Uuid,
	r: &RecoveryControlRequest,
	absence: std::time::Duration,
	keyring: &crate::security::KeyRing,
) -> Result<RecoveryControlResponse> {
	if !r.known_journal_epoch.is_empty() {
		return super::journal_grant::control(pool, context, caller, r, absence, keyring).await;
	}
	if r.request_snapshot
		|| r.complete
		|| r.s3_reconciled
		|| r.recipient_generation == 0
		|| r.recipient_generation > i64::MAX as u64
		|| r.decision_generation == 0
		|| r.decision_generation > i64::MAX as u64
		|| r.installation_id != context.installation.as_bytes()
		|| r.sender_site_id != caller.as_bytes()
	{
		return Err(StateError::Peer("RECOVERY_BATCH_CONTRACT"));
	}
	let id = |bytes: &[u8]| wire::uuid(bytes).map_err(|e| StateError::Peer(e.0));
	let operation = id(&r.recovery_operation_id)?;
	let grant = id(&r.grant_id)?;
	let snapshot = id(&r.snapshot_id)?;
	let manifest = super::snapshot::grant::authorize(pool, context, caller, grant, operation, snapshot).await?;
	if !r.manifest_sha256.is_empty() && manifest.manifest_sha256 != r.manifest_sha256 {
		return Err(StateError::Peer("RECOVERY_CHECKPOINT_HASH"));
	}
	let db = pool.get().await?;
	let recipient = recipient_epoch(&**db, caller, &r.recipient_journal_epoch).await?;
	let exact: bool = db
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.snapshot_grant g JOIN hydra.recovery_operation o ON o.id=g.operation_id WHERE g.id=$1 AND g.decision_generation=$2 AND o.request_body->>'recipientJournalEpoch'=$3)",
			&[&grant, &(r.decision_generation as i64),&recipient.to_string()],
		)
		.await?
		.get(0);
	if !exact {
		return Err(StateError::Peer("RECOVERY_DECISION_SCOPE"));
	}
	drop(db);
	let permit = super::permit::Permit { operation, grant };
	let batch = r.recovery_batch.as_ref().ok_or(StateError::Peer("RECOVERY_BATCH_CONTRACT"))?;
	if let Err(error) = check_batch_epoch(batch, recipient) {
		if matches!(error, StateError::Peer("RECOVERY_RECIPIENT_EPOCH_MISMATCH")) {
			let mut db = pool.get().await?;
			let tx = db.transaction().await?;
			tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
			reject_epoch(&tx, operation, caller).await?;
			tx.commit().await?;
		}
		return Err(error);
	}
	let result = crate::replication::receive::recovery(pool, context, caller, batch, absence, &permit).await?;
	if matches!(result.result, Some(crate::replication::batch_result::Result::Ack(_))) {
		crate::replication::apply::recovery(pool, context, keyring, caller, &permit).await?;
	}
	Ok(RecoveryControlResponse {
		batch_result: Some(result),
		phase: "catchup".into(),
		..Default::default()
	})
}
