use super::{
	operations::{self, Lease},
	worker::Worker,
};
use crate::{
	replication::{self as p, connector},
	state::{Result, StateError},
};
use serde_json::json;
use uuid::Uuid;

pub(super) async fn start(worker: &Worker, lease: &Lease) -> Result<()> {
	let service = worker.peer.as_ref().ok_or(StateError::PeerBootstrapRequired)?;
	let remote = lease.remote.ok_or(StateError::Configuration)?;
	let target = service.config.sites.iter().find(|s| s.id == remote).ok_or(StateError::Configuration)?;
	let pool = &worker.management.recovery_pool;
	p::journal::publish(pool, 100).await?;
	let db = pool.get().await?;
	if db.projection_generation() != Some(lease.expected_generation) {
		return Err(StateError::Peer("RECOVERY_PROJECTION_CHANGED"));
	}
	let r=db.query_one("SELECT s.epoch,s.last_sequence,p.remote_epoch,GREATEST(p.received_seq,COALESCE(t.received_through,0))::bigint FROM publication_state s CROSS JOIN peer_state p LEFT JOIN hydra.peer_transport_segment t ON t.producer_site=p.remote_site_id AND t.epoch=p.remote_epoch AND t.generation=current_setting('hydra.projection_generation')::bigint WHERE p.remote_site_id=$1", &[&remote]).await?;
	let epoch: Uuid = r.get(0);
	let published: i64 = r.get(1);
	let known: Uuid = r.get::<_, Option<Uuid>>(2).ok_or(StateError::Peer("RECOVERY_JOURNAL_EPOCH_REQUIRED"))?;
	let received: i64 = r.get(3);
	drop(db);
	let mut client = connector::connect(service, target).await?;
	let reply = client
		.recovery_control(connector::request(
			p::RecoveryControlRequest {
				installation_id: service.context.installation.as_bytes().to_vec(),
				sender_site_id: service.context.site.as_bytes().to_vec(),
				recovery_operation_id: lease.id.as_bytes().to_vec(),
				decision_generation: lease.decision_generation as u64,
				recipient_generation: lease.expected_generation as u64,
				request_journal: true,
				known_journal_epoch: known.as_bytes().to_vec(),
				journal_after_sequence: received as u64,
				recipient_published_through: published as u64,
				recipient_journal_epoch: epoch.as_bytes().to_vec(),
				..Default::default()
			},
			service,
		)?)
		.await
		.map_err(|e| {
			if e.code() == tonic::Code::FailedPrecondition {
				StateError::Peer("RECOVERY_JOURNAL_UNAVAILABLE")
			} else {
				StateError::Unavailable
			}
		})?
		.into_inner();
	let grant = p::wire::uuid(&reply.grant_id).map_err(|_| StateError::Peer("RECOVERY_JOURNAL_GRANT_REQUIRED"))?;
	if reply.phase != "complete"
		|| !reply.snapshot_id.is_empty()
		|| reply.journal_epoch != known.as_bytes()
		|| reply.published_through > i64::MAX as u64
		|| reply.oldest_retained_sequence == 0
		|| reply.oldest_retained_sequence - 1 > received as u64
		|| reply.published_through < received as u64
		|| reply.recipient_applied_through > reply.recipient_received_through
		|| reply.recipient_received_through > published as u64
	{
		return Err(StateError::Peer("RECOVERY_JOURNAL_OFFER_RECEIPT"));
	}
	let mut progress = lease.progress.clone();
	progress["grantId"] = json!(grant);
	progress["journalEpoch"] = json!(known);
	progress["journalAfter"] = json!(received.to_string());
	progress["journalInitialPublished"] = json!(published.to_string());
	progress["journalThrough"] = json!(reply.published_through.to_string());
	progress["donorThrough"] = json!(reply.published_through.to_string());
	progress["candidateGeneration"] = json!(lease.expected_generation.to_string());
	operations::advance(pool, lease, "catchup", &progress).await?;
	operations::release(pool, lease).await
}
