use super::{decision, operations::Lease, worker::Worker};
use crate::{
	replication::{self as p, connector},
	state::{Result, StateError},
};
use prost::Message;
use serde_json::json;
use uuid::Uuid;

fn id(progress: &serde_json::Value, name: &str) -> Result<Uuid> {
	progress[name]
		.as_str()
		.and_then(|s| Uuid::parse_str(s).ok())
		.ok_or(StateError::Peer("RECOVERY_PROGRESS_FORMAT"))
}
fn generation(lease: &Lease) -> Result<i64> {
	lease.progress["candidateGeneration"]
		.as_str()
		.and_then(|s| s.parse::<i64>().ok())
		.filter(|n| *n > 0)
		.ok_or(StateError::Peer("RECOVERY_CANDIDATE_REQUIRED"))
}
async fn validate(tx: &tokio_postgres::Transaction<'_>, lease: &Lease, generation: i64) -> Result<()> {
	decision::check(tx, lease.id, lease.remote.ok_or(StateError::Configuration)?).await?;
	if lease.progress["s3Reconciled"] != true || lease.progress["reconciliationGeneration"].as_str() != Some(generation.to_string().as_str()) {
		return Err(StateError::Peer("RECOVERY_RECONCILIATION_REQUIRED"));
	}
	let active:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM hydra.projection_generation g JOIN hydra.projection_state s ON s.active_generation=g.generation WHERE g.generation=$1 AND g.state='active' AND (g.recovery_operation_id=$2 OR ($3::boolean AND g.generation=$4)))", &[&generation,&lease.id,&(lease.kind=="rejoin_journal"),&lease.expected_generation]).await?.get(0);
	let missing:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM bucket_source b JOIN virtual_bucket v ON v.id=b.bucket_id JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id LEFT JOIN hydra.recovery_binding_scan r ON r.operation_id=$1 AND r.binding_id=b.id WHERE b.desired_enabled AND NOT v.deleted AND (r.state IS DISTINCT FROM 'complete' OR r.generation<>$2 OR (r.config_generation,r.credential_generation,r.mode_epoch) IS DISTINCT FROM(s.config_generation,c.generation,b.mode_epoch) OR b.applied_state<>'active' OR s.deleted OR c.deleted))", &[&lease.id,&generation]).await?.get(0);
	if !active || missing {
		return Err(StateError::Peer("RECOVERY_RECONCILIATION_REQUIRED"));
	}
	let cutoff = lease.progress["dirtyCutoff"]
		.as_str()
		.and_then(|s| s.parse::<i64>().ok())
		.filter(|n| *n >= 0)
		.ok_or(StateError::Peer("RECOVERY_DIRTY_PROOF_REQUIRED"))?;
	let pending: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.recovery_key_delta WHERE operation_id=$1 AND generation=$2 AND change_order<=$3 AND NOT accounted)",
			&[&lease.id, &generation, &cutoff],
		)
		.await?
		.get(0);
	if pending {
		return Err(StateError::Peer("RECOVERY_DIRTY_KEY_UNRESOLVED"));
	}
	Ok(())
}

pub(super) async fn step(worker: &Worker, lease: &Lease) -> Result<()> {
	let service = worker.peer.as_ref().ok_or(StateError::PeerBootstrapRequired)?;
	let remote = lease.remote.ok_or(StateError::Configuration)?;
	let target = service.config.sites.iter().find(|s| s.id == remote).ok_or(StateError::Configuration)?;
	let pool = &worker.management.recovery_pool;
	let generation = generation(lease)?;
	{
		let mut db = pool.get().await?;
		let tx = db.transaction().await?;
		tx.query_one("SELECT hydra.management_guard()", &[]).await?;
		validate(&tx, lease, generation).await?;
		tx.commit().await?;
	}
	let journal_only = lease.kind == "rejoin_journal";
	let manifest = if journal_only {
		None
	} else {
		let import = id(&lease.progress, "importId")?;
		Some(
			p::SnapshotManifest::decode(
				pool.get()
					.await?
					.query_one(
						"SELECT manifest_bytes FROM hydra.snapshot_manifest WHERE id=$1 AND lifecycle='complete'",
						&[&import],
					)
					.await?
					.get::<_, Vec<u8>>(0)
					.as_slice(),
			)
			.map_err(|_| StateError::Peer("SNAPSHOT_MANIFEST_FORMAT"))?,
		)
	};
	let epoch: Uuid = pool.get().await?.query_one("SELECT epoch FROM publication_state", &[]).await?.get(0);
	let mut client = connector::connect(service, target).await?;
	let mut renewed_progress = lease.progress.clone();
	if lease.progress["checkpointAcked"] != true {
		super::renew::access(worker, lease, epoch, &mut client, &mut renewed_progress, false).await?;
	}
	let mut request = p::RecoveryControlRequest {
		installation_id: service.context.installation.as_bytes().to_vec(),
		sender_site_id: service.context.site.as_bytes().to_vec(),
		recovery_operation_id: lease.id.as_bytes().to_vec(),
		grant_id: id(&lease.progress, "grantId")?.as_bytes().to_vec(),
		snapshot_id: manifest.as_ref().map(|m| m.snapshot_id.clone()).unwrap_or_default(),
		decision_generation: lease.decision_generation as u64,
		recipient_generation: generation as u64,
		manifest_sha256: manifest.as_ref().map(|m| m.manifest_sha256.clone()).unwrap_or_default(),
		known_journal_epoch: if journal_only {
			id(&lease.progress, "journalEpoch")?.as_bytes().to_vec()
		} else {
			Vec::new()
		},
		s3_reconciled: true,
		recipient_journal_epoch: epoch.as_bytes().to_vec(),
		..Default::default()
	};
	if lease.progress["checkpointAcked"] != true {
		let ack = client
			.recovery_control(connector::request(request.clone(), service)?)
			.await
			.map_err(remote_error)?
			.into_inner();
		if !ack.checkpoint_durable {
			return Err(StateError::Peer("RECOVERY_CHECKPOINT_NOT_DURABLE"));
		}
		let mut db = pool.get().await?;
		let tx = db.transaction().await?;
		tx.query_one("SELECT hydra.management_guard()", &[]).await?;
		validate(&tx, lease, generation).await?;
		let mut progress = renewed_progress.clone();
		progress["checkpointAcked"] = json!(true);
		let n=tx.execute("UPDATE hydra.recovery_operation SET progress=$4,revision=gen_random_uuid(),updated_at=clock_timestamp() WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND phase='checkpoint'", &[&lease.id,&lease.worker,&lease.token,&progress]).await?;
		if n != 1 {
			return Err(StateError::StaleLease);
		}
		tx.execute(
			"UPDATE peer_state SET mode='connected',gate_reason=NULL,last_seen=clock_timestamp() WHERE remote_site_id=$1",
			&[&remote],
		)
		.await?;
		tx.commit().await?;
	}
	// The local connector remains paused until this job completes. The donor
	// opens only after the recipient has durably opened, avoiding mirror-gate races.
	request.complete = true;
	let final_reply = client.recovery_control(connector::request(request.clone(), service)?).await;
	let ack = match final_reply {
		Ok(reply) => reply.into_inner(),
		Err(error)
			if !journal_only
				&& lease.progress["checkpointAcked"] == true
				&& matches!(error.code(), tonic::Code::FailedPrecondition | tonic::Code::PermissionDenied) =>
		{
			super::renew::access(worker, lease, epoch, &mut client, &mut renewed_progress, true).await?;
			client
				.recovery_control(connector::request(request, service)?)
				.await
				.map_err(remote_error)?
				.into_inner()
		}
		Err(error) => return Err(remote_error(error)),
	};
	if !ack.checkpoint_durable || !ack.completed {
		return Err(StateError::Peer("RECOVERY_CHECKPOINT_NOT_DURABLE"));
	}
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT hydra.management_guard()", &[]).await?;
	validate(&tx, lease, generation).await?;
	let n=tx.execute("UPDATE hydra.recovery_operation SET phase='complete',safe_error=NULL,revision=gen_random_uuid(),updated_at=clock_timestamp(),lease_until=NULL WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND phase='checkpoint'", &[&lease.id,&lease.worker,&lease.token]).await?;
	if n != 1 {
		return Err(StateError::StaleLease);
	}
	tx.execute(
		"UPDATE hydra.peer_join_state SET completed=true,completed_at=clock_timestamp() WHERE operation_id=$1 AND donor_site=$2 AND NOT completed",
		&[&lease.id, &remote],
	)
	.await?;
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result) VALUES($1,'site',$2,'recovery.completed',$3,'success')",
		&[&Uuid::new_v4(), &service.context.site, &vec![lease.id, remote]],
	)
	.await?;
	tx.commit().await?;
	Ok(())
}

fn remote_error(status: tonic::Status) -> StateError {
	if matches!(
		status.code(),
		tonic::Code::FailedPrecondition | tonic::Code::PermissionDenied | tonic::Code::Unauthenticated
	) {
		StateError::Peer("RECOVERY_REMOTE_DECISION_REJECTED")
	} else {
		StateError::Unavailable
	}
}
