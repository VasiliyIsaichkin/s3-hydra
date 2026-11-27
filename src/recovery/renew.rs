//! Renew a durable operator decision, not an expired bearer. This is background
//! metadata traffic; long S3 walks do not depend on a live WAN grant.
use super::{
	operations::{self, Lease},
	worker::Worker,
};
use crate::{
	replication::{self as p, connector, replication_client::ReplicationClient},
	state::{Result, StateError},
};
use serde_json::Value;
use tonic::transport::Channel;
use uuid::Uuid;

pub(super) async fn access(
	worker: &Worker,
	lease: &Lease,
	epoch: Uuid,
	client: &mut ReplicationClient<Channel>,
	progress: &mut Value,
	force: bool,
) -> Result<()> {
	if !matches!(lease.kind.as_str(), "rejoin_snapshot" | "rejoin_journal") {
		return Ok(());
	}
	let pool = &worker.management.recovery_pool;
	let now: i64 = pool
		.get()
		.await?
		.query_one("SELECT extract(epoch FROM clock_timestamp())::bigint", &[])
		.await?
		.get(0);
	let last = progress
		.get("grantRenewedAt")
		.map(|v| {
			v.as_str()
				.and_then(|s| s.parse::<i64>().ok())
				.filter(|n| *n >= 0)
				.ok_or(StateError::Peer("RECOVERY_PROGRESS_FORMAT"))
		})
		.transpose()?;
	if !force && last.is_some_and(|last| last <= now && now - last < 1800) {
		return Ok(());
	}
	let service = worker.peer.as_ref().ok_or(StateError::PeerBootstrapRequired)?;
	let journal = lease.kind == "rejoin_journal";
	let counter = |name: &str| {
		progress[name]
			.as_str()
			.and_then(|s| s.parse::<u64>().ok())
			.filter(|n| *n <= i64::MAX as u64)
			.ok_or(StateError::Peer("RECOVERY_RENEWAL_CONTEXT_REQUIRED"))
	};
	let known = if journal {
		progress["journalEpoch"]
			.as_str()
			.and_then(|s| Uuid::parse_str(s).ok())
			.ok_or(StateError::Peer("RECOVERY_RENEWAL_CONTEXT_REQUIRED"))?
			.as_bytes()
			.to_vec()
	} else {
		Vec::new()
	};
	let offer = client
		.recovery_control(connector::request(
			p::RecoveryControlRequest {
				installation_id: service.context.installation.as_bytes().to_vec(),
				sender_site_id: service.context.site.as_bytes().to_vec(),
				recovery_operation_id: lease.id.as_bytes().to_vec(),
				decision_generation: lease.decision_generation as u64,
				request_snapshot: !journal,
				request_journal: journal,
				known_journal_epoch: known,
				journal_after_sequence: if journal { counter("journalAfter")? } else { 0 },
				recipient_published_through: if journal { counter("journalInitialPublished")? } else { 0 },
				recipient_generation: if journal { lease.expected_generation as u64 } else { 0 },
				recipient_journal_epoch: epoch.as_bytes().to_vec(),
				..Default::default()
			},
			service,
		)?)
		.await
		.map_err(|s| match s.code() {
			tonic::Code::PermissionDenied | tonic::Code::FailedPrecondition | tonic::Code::Unauthenticated => {
				StateError::Peer("RECOVERY_REMOTE_DECISION_REJECTED")
			}
			_ => StateError::Unavailable,
		})?
		.into_inner();
	if offer.phase != "complete" {
		return Err(StateError::Peer("RECOVERY_RENEWAL_PENDING"));
	}
	let same = |raw: &[u8], name: &str| {
		p::wire::uuid(raw)
			.ok()
			.is_some_and(|id| progress[name].as_str() == Some(id.to_string().as_str()))
	};
	if !same(&offer.grant_id, "grantId")
		|| !journal && !same(&offer.snapshot_id, "snapshotId")
		|| journal && (!same(&offer.journal_epoch, "journalEpoch") || offer.published_through != counter("journalThrough")?)
	{
		return Err(StateError::Peer("RECOVERY_DONOR_CHANGED"));
	}
	progress["grantRenewedAt"] = serde_json::json!(now.to_string());
	operations::advance(pool, lease, &lease.phase, progress).await
}
