use crate::{
	replication::{RecoveryControlRequest, RecoveryControlResponse, SnapshotManifest, journal::Context},
	state::{Result, StateError, database::Pool},
};
use prost::Message;
use uuid::Uuid;
pub async fn issue(pool: &Pool, context: Context, snapshot: Uuid, operation: Uuid, recipient: Uuid, generation: i64) -> Result<Uuid> {
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	let id = issue_in(&tx, context, snapshot, operation, recipient, generation).await?;
	tx.commit().await?;
	Ok(id)
}
pub async fn issue_in(
	tx: &tokio_postgres::Transaction<'_>,
	context: Context,
	snapshot: Uuid,
	operation: Uuid,
	recipient: Uuid,
	generation: i64,
) -> Result<Uuid> {
	if generation <= 0 || operation.is_nil() || recipient == context.site {
		return Err(StateError::Peer("SNAPSHOT_GRANT_CONTRACT"));
	}
	tx.query_one("SELECT pg_advisory_xact_lock(3829910791)", &[]).await?;
	let row = tx
		.query_opt(
			"SELECT manifest_bytes FROM hydra.snapshot_manifest WHERE id=$1 AND lifecycle='complete' AND direction='export' AND site_id=$2 AND recipient_site_id=$3",
			&[&snapshot, &context.site, &recipient],
		)
		.await?
		.ok_or(StateError::Peer("SNAPSHOT_NOT_AVAILABLE"))?;
	let manifest = SnapshotManifest::decode(row.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Configuration)?;
	if manifest.installation_id != context.installation.as_bytes() {
		return Err(StateError::Peer("SNAPSHOT_GRANT_CONTRACT"));
	}
	let live: bool = tx
		.query_one("SELECT EXISTS(SELECT 1 FROM site WHERE id=$1 AND NOT deleted)", &[&recipient])
		.await?
		.get(0);
	if !live {
		return Err(StateError::Peer("SNAPSHOT_RECIPIENT_RETIRED"));
	}
	let id = Uuid::new_v4();
	let renewed=tx.execute("INSERT INTO hydra.snapshot_grant(id,snapshot_id,operation_id,installation_id,source_site,recipient_site,decision_generation,manifest_hash,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,clock_timestamp()+interval '24 hours') ON CONFLICT(operation_id,snapshot_id,recipient_site,decision_generation) DO UPDATE SET expires_at=EXCLUDED.expires_at WHERE NOT snapshot_grant.revoked AND snapshot_grant.installation_id=EXCLUDED.installation_id AND snapshot_grant.source_site=EXCLUDED.source_site AND snapshot_grant.manifest_hash=EXCLUDED.manifest_hash",&[&id,&snapshot,&operation,&context.installation,&context.site,&recipient,&generation,&manifest.manifest_sha256]).await?;
	if renewed != 1 {
		return Err(StateError::Peer("SNAPSHOT_GRANT_REVOKED"));
	}
	let id: Uuid = tx
		.query_one(
			"SELECT id FROM hydra.snapshot_grant WHERE operation_id=$1 AND snapshot_id=$2 AND recipient_site=$3 AND decision_generation=$4",
			&[&operation, &snapshot, &recipient, &generation],
		)
		.await?
		.get(0);
	tx.execute(
		"INSERT INTO hydra.snapshot_pin(snapshot_id,kind,pin_id) VALUES($1,'grant',$2) ON CONFLICT DO NOTHING",
		&[&snapshot, &id],
	)
	.await?;
	Ok(id)
}
pub async fn authorize(pool: &Pool, context: Context, caller: Uuid, grant: Uuid, operation: Uuid, snapshot: Uuid) -> Result<SnapshotManifest> {
	let db = pool.get().await?;
	let row=db.query_opt("SELECT m.manifest_bytes,g.manifest_hash FROM hydra.snapshot_grant g JOIN hydra.snapshot_manifest m ON m.id=g.snapshot_id JOIN site s ON s.id=g.recipient_site WHERE g.id=$1 AND g.operation_id=$2 AND g.snapshot_id=$3 AND g.installation_id=$4 AND g.source_site=$5 AND g.recipient_site=$6 AND NOT g.revoked AND g.expires_at>clock_timestamp() AND NOT s.deleted AND m.lifecycle='complete' AND m.direction='export'",&[&grant,&operation,&snapshot,&context.installation,&context.site,&caller]).await?.ok_or(StateError::Peer("SNAPSHOT_GRANT_REQUIRED"))?;
	let manifest = SnapshotManifest::decode(row.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_MANIFEST_FORMAT"))?;
	super::codec::validate_manifest(&manifest)?;
	if super::codec::manifest_hash(&manifest)? != row.get::<_, Vec<u8>>(1) {
		return Err(StateError::Peer("SNAPSHOT_MANIFEST_INTEGRITY"));
	}
	Ok(manifest)
}
pub async fn checkpoint(pool: &Pool, context: Context, caller: Uuid, value: &RecoveryControlRequest) -> Result<RecoveryControlResponse> {
	let id = crate::replication::wire::uuid;
	if value.installation_id != context.installation.as_bytes()
		|| value.sender_site_id != caller.as_bytes()
		|| value.recipient_generation == 0
		|| value.recipient_generation > i64::MAX as u64
		|| value.decision_generation == 0
		|| value.decision_generation > i64::MAX as u64
		|| value.complete && !value.s3_reconciled
	{
		return Err(StateError::Peer("RECOVERY_CHECKPOINT_CONTRACT"));
	}
	let grant = id(&value.grant_id).map_err(|e| StateError::Peer(e.0))?;
	let operation = id(&value.recovery_operation_id).map_err(|e| StateError::Peer(e.0))?;
	let snapshot = id(&value.snapshot_id).map_err(|e| StateError::Peer(e.0))?;
	let recipient_epoch = id(&value.recipient_journal_epoch).map_err(|e| StateError::Peer(e.0))?;
	if value.complete {
		// A lost final reply remains resolvable after the acknowledged transport
		// bytes are retired. This is a receipt lookup, never a new grant/gate clear.
		let db = pool.get().await?;
		let known:bool=db.query_one("SELECT EXISTS(SELECT 1 FROM hydra.snapshot_checkpoint_ack a JOIN hydra.snapshot_grant g ON g.id=a.grant_id JOIN site s ON s.id=g.recipient_site WHERE g.id=$1 AND g.operation_id=$2 AND g.installation_id=$3 AND g.source_site=$4 AND g.recipient_site=$5 AND g.decision_generation=$6 AND a.recipient_generation=$7 AND a.manifest_hash=$8 AND g.manifest_hash=$8 AND g.snapshot_id=$9 AND a.recipient_epoch=$10 AND a.completed AND a.s3_reconciled AND NOT g.revoked AND NOT s.deleted)", &[&grant,&operation,&context.installation,&context.site,&caller,&(value.decision_generation as i64),&(value.recipient_generation as i64),&value.manifest_sha256,&snapshot,&recipient_epoch]).await?.get(0);
		if known {
			return Ok(RecoveryControlResponse {
				checkpoint_durable: true,
				completed: true,
				..Default::default()
			});
		}
	}
	let manifest = authorize(pool, context, caller, grant, operation, snapshot).await?;
	if manifest.manifest_sha256 != value.manifest_sha256 {
		return Err(StateError::Peer("RECOVERY_CHECKPOINT_HASH"));
	}
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	super::super::peer_control::recipient_epoch(&*tx, caller, &value.recipient_journal_epoch).await?;
	let peer_request: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.recovery_operation WHERE id=$1 AND request_body->>'peerRequest'='true')",
			&[&operation],
		)
		.await?
		.get(0);
	if peer_request {
		super::super::decision::check(&tx, operation, caller).await?;
	}
	let permitted: bool = tx
		.query_one(
			"SELECT NOT revoked AND expires_at>clock_timestamp() AND decision_generation=$2 FROM hydra.snapshot_grant WHERE id=$1 FOR UPDATE",
			&[&grant, &(value.decision_generation as i64)],
		)
		.await?
		.get(0);
	if !permitted {
		return Err(StateError::StaleLease);
	}
	tx.execute("INSERT INTO hydra.snapshot_checkpoint_ack(grant_id,recipient_generation,manifest_hash,s3_reconciled,completed,recipient_epoch) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(grant_id) DO UPDATE SET s3_reconciled=snapshot_checkpoint_ack.s3_reconciled OR excluded.s3_reconciled,completed=snapshot_checkpoint_ack.completed OR excluded.completed,recipient_epoch=COALESCE(snapshot_checkpoint_ack.recipient_epoch,excluded.recipient_epoch) WHERE snapshot_checkpoint_ack.recipient_generation=excluded.recipient_generation AND snapshot_checkpoint_ack.manifest_hash=excluded.manifest_hash AND (snapshot_checkpoint_ack.recipient_epoch IS NULL OR snapshot_checkpoint_ack.recipient_epoch=excluded.recipient_epoch)",&[&grant,&(value.recipient_generation as i64),&value.manifest_sha256,&value.s3_reconciled,&value.complete,&recipient_epoch]).await?;
	let row = tx
		.query_one(
			"SELECT recipient_generation,manifest_hash,completed,recipient_epoch FROM hydra.snapshot_checkpoint_ack WHERE grant_id=$1",
			&[&grant],
		)
		.await?;
	if row.get::<_, i64>(0) != value.recipient_generation as i64
		|| row.get::<_, Vec<u8>>(1) != value.manifest_sha256
		|| row.get::<_, Option<Uuid>>(3) != Some(recipient_epoch)
	{
		return Err(StateError::Peer("RECOVERY_CHECKPOINT_EQUIVOCATION"));
	}
	tx.execute(
		"INSERT INTO hydra.snapshot_pin(snapshot_id,kind,pin_id) VALUES($1,'checkpoint',$2) ON CONFLICT DO NOTHING",
		&[&snapshot, &grant],
	)
	.await?;
	if peer_request && value.complete {
		tx.execute(
			"UPDATE peer_state SET mode='connected',gate_reason=NULL,last_seen=clock_timestamp() WHERE remote_site_id=$1",
			&[&caller],
		)
		.await?;
	}
	tx.commit().await?;
	Ok(RecoveryControlResponse {
		checkpoint_durable: true,
		completed: row.get(2),
		..Default::default()
	})
}
