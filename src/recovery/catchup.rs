use super::{
	operations::{self, Lease},
	permit::Permit,
	worker::Worker,
};
use crate::{
	replication::{self as p, connector, replication_client::ReplicationClient, service::Service},
	state::{Result, StateError, database::Pool, projection::Candidate},
};
use prost::Message;
use tonic::transport::Channel;
use uuid::Uuid;

fn counter(progress: &serde_json::Value, name: &str) -> Result<Option<u64>> {
	progress
		.get(name)
		.map(|v| {
			v.as_str()
				.and_then(|s| s.parse::<u64>().ok())
				.filter(|n| *n <= i64::MAX as u64)
				.ok_or(StateError::Peer("RECOVERY_PROGRESS_FORMAT"))
		})
		.transpose()
}
fn id(progress: &serde_json::Value, name: &str) -> Result<Uuid> {
	progress[name]
		.as_str()
		.and_then(|s| Uuid::parse_str(s).ok())
		.ok_or(StateError::Peer("RECOVERY_PROGRESS_FORMAT"))
}
fn problem(code: &str) -> StateError {
	StateError::Peer(if code == "OUT_OF_ORDER_RETRY" {
		"RECOVERY_JOURNAL_ORDER_RETRY"
	} else {
		"RECOVERY_JOURNAL_UNAVAILABLE"
	})
}
async fn heartbeat(client: &mut ReplicationClient<Channel>, service: &Service, epoch: Uuid, published: u64) -> Result<p::HeartbeatResponse> {
	let ack = client
		.heartbeat(connector::request(
			p::HeartbeatRequest {
				installation_id: service.context.installation.as_bytes().to_vec(),
				sender_site_id: service.context.site.as_bytes().to_vec(),
				journal_epoch: epoch.as_bytes().to_vec(),
				published_through: published,
				observed_clock: None,
			},
			service,
		)?)
		.await
		.map_err(|_| StateError::Unavailable)?
		.into_inner();
	if ack.accepted_epoch != epoch.as_bytes() || ack.applied_through > ack.durable_received_through || ack.durable_received_through > published {
		return Err(StateError::Peer("RECOVERY_ACK_BOUNDS"));
	}
	Ok(ack)
}
async fn remote_position(pool: &Pool, remote: Uuid, published: u64, ack: &p::HeartbeatResponse) -> Result<(u64, u64)> {
	let Some(cp) = &ack.checkpoint else {
		return Ok((ack.durable_received_through, ack.applied_through));
	};
	if cp.projection_generation == 0
		|| cp.projection_generation > i64::MAX as u64
		|| cp.manifest_sha256.len() != 32
		|| cp.snapshot_applied_through > cp.snapshot_received_through
		|| cp.segment_applied_through > cp.segment_received_through
		|| cp.snapshot_received_through > cp.segment_received_through
		|| cp.segment_received_through > published
	{
		return Err(StateError::Peer("RECOVERY_ACK_BOUNDS"));
	}
	let db = pool.get().await?;
	let epoch = p::wire::uuid(&ack.accepted_epoch).map_err(|_| StateError::Peer("RECOVERY_ACK_BOUNDS"))?;
	// Recovery and ordinary delivery use the same epoch/identity/rollback proof.
	super::frontier::remote::verify(&**db, remote, epoch, cp).await?;
	Ok((
		ack.durable_received_through.max(cp.segment_received_through),
		ack.applied_through.max(cp.segment_applied_through),
	))
}
async fn local_position(pool: &Pool, remote: Uuid) -> Result<(Uuid, u64, u64, u64)> {
	let db = pool.get().await?;
	let r=db.query_one("SELECT s.epoch,s.last_sequence::bigint,GREATEST(p.received_seq,COALESCE(t.received_through,0))::bigint,GREATEST(p.applied_seq,COALESCE(t.applied_through,0))::bigint FROM publication_state s CROSS JOIN peer_state p LEFT JOIN hydra.peer_transport_segment t ON t.generation=current_setting('hydra.projection_generation')::bigint AND t.producer_site=p.remote_site_id AND t.epoch=p.remote_epoch WHERE p.remote_site_id=$1", &[&remote]).await?;
	Ok((r.get(0), r.get::<_, i64>(1) as u64, r.get::<_, i64>(2) as u64, r.get::<_, i64>(3) as u64))
}
async fn save_raw_ack(pool: &Pool, lease: &Lease, remote: Uuid, epoch: Uuid, ack: &p::HeartbeatResponse) -> Result<()> {
	let db = pool.get().await?;
	let n=db.execute("UPDATE peer_state p SET acked_seq=GREATEST(p.acked_seq,$3),remote_applied_seq=GREATEST(p.remote_applied_seq,$4) FROM publication_state s WHERE p.remote_site_id=$1 AND s.epoch=$2 AND s.last_sequence>=$3 AND EXISTS(SELECT 1 FROM hydra.recovery_operation WHERE id=$5 AND owner_instance=$6 AND lease_token=$7 AND lease_until>clock_timestamp())", &[&remote,&epoch,&(ack.durable_received_through as i64),&(ack.applied_through as i64),&lease.id,&lease.worker,&lease.token]).await?;
	if n != 1 {
		return Err(StateError::StaleLease);
	}
	Ok(())
}

pub(super) async fn step(worker: &Worker, lease: &Lease) -> Result<()> {
	let service = worker.peer.as_ref().ok_or(StateError::PeerBootstrapRequired)?;
	let remote = lease.remote.ok_or(StateError::Configuration)?;
	let target = service.config.sites.iter().find(|s| s.id == remote).ok_or(StateError::Configuration)?;
	let pool = &worker.management.recovery_pool;
	let final_pass = lease.progress["s3Reconciled"] == true;
	let journal_only = lease.kind == "rejoin_journal";
	let candidate = if final_pass || journal_only {
		None
	} else {
		Some(Candidate::begin(pool, lease.expected_generation, lease.id, lease.worker).await?)
	};
	let generation = if let Some(candidate) = &candidate {
		candidate.generation
	} else if journal_only {
		let db = pool.get().await?;
		if db.projection_generation() != Some(lease.expected_generation) {
			return Err(StateError::Peer("RECOVERY_PROJECTION_CHANGED"));
		}
		lease.expected_generation
	} else {
		let db = pool.get().await?;
		let row=db.query_opt("SELECT g.generation FROM hydra.projection_generation g JOIN hydra.projection_state s ON s.active_generation=g.generation WHERE g.recovery_operation_id=$1 AND g.state='active'", &[&lease.id]).await?.ok_or(StateError::Peer("RECOVERY_PROJECTION_CHANGED"))?;
		row.get(0)
	};
	if counter(&lease.progress, "candidateGeneration")? != Some(generation as u64) {
		return Err(StateError::Peer("RECOVERY_CANDIDATE_REQUIRED"));
	}
	let scoped = candidate.as_ref().map_or_else(|| pool.clone(), |c| c.pool(pool));
	let manifest = if journal_only {
		None
	} else {
		let imported = id(&lease.progress, "importId")?;
		Some(
			p::SnapshotManifest::decode(
				pool.get()
					.await?
					.query_one(
						"SELECT manifest_bytes FROM hydra.snapshot_manifest WHERE id=$1 AND lifecycle='complete'",
						&[&imported],
					)
					.await?
					.get::<_, Vec<u8>>(0)
					.as_slice(),
			)
			.map_err(|_| StateError::Peer("SNAPSHOT_MANIFEST_FORMAT"))?,
		)
	};
	let donor_epoch = if let Some(m) = &manifest {
		p::wire::uuid(&m.journal_epoch).map_err(|_| StateError::Peer("RECOVERY_JOURNAL_EPOCH"))?
	} else {
		id(&lease.progress, "journalEpoch")?
	};
	let grant = id(&lease.progress, "grantId")?;
	let permit = Permit { operation: lease.id, grant };
	let mut progress = lease.progress.clone();
	if counter(&progress, "localEnqueueBarrier")?.is_none() {
		let barrier: i64 = pool
			.get()
			.await?
			.query_one(
				"SELECT COALESCE(max(enqueue_order),0)::bigint FROM outbox_event WHERE payload_format='protobuf_event_v1'",
				&[],
			)
			.await?
			.get(0);
		progress["localEnqueueBarrier"] = serde_json::json!(barrier.to_string());
	}
	p::journal::publish(pool, 100).await?;
	if let Some(candidate) = &candidate {
		super::overlay::catch_up(pool, service.context, &worker.management.keyring, candidate).await?;
	}
	let (epoch, published, received, _) = local_position(&scoped, remote).await?;
	let mut client = connector::connect(service, target).await?;
	super::renew::access(worker, lease, epoch, &mut client, &mut progress, false).await?;
	let hello = client
		.hello(connector::request(
			p::HelloRequest {
				installation_id: service.context.installation.as_bytes().to_vec(),
				site_id: service.context.site.as_bytes().to_vec(),
				min_protocol_version: p::wire::PROTOCOL_VERSION,
				max_protocol_version: p::wire::PROTOCOL_VERSION,
				journal_epoch: epoch.as_bytes().to_vec(),
				last_received_sequence: received,
			},
			service,
		)?)
		.await
		.map_err(|_| StateError::Unavailable)?
		.into_inner();
	if hello.installation_id != service.context.installation.as_bytes()
		|| hello.site_id != remote.as_bytes()
		|| hello.journal_epoch != donor_epoch.as_bytes()
		|| hello.selected_protocol_version != p::wire::PROTOCOL_VERSION
		|| hello.published_through > i64::MAX as u64
	{
		return Err(StateError::Peer("RECOVERY_DONOR_CHANGED"));
	}
	let donor_through = counter(&progress, "donorThrough")?.unwrap_or(hello.published_through);
	if donor_through > hello.published_through {
		return Err(StateError::Peer("RECOVERY_JOURNAL_ROLLBACK"));
	}
	progress["donorThrough"] = serde_json::json!(donor_through.to_string());
	operations::advance(pool, lease, "catchup", &progress).await?;
	let event_limit = service.config.batch_events.min(hello.max_batch_events as usize);
	let byte_limit = (service.config.max_message_bytes - 16).min(hello.max_batch_bytes.saturating_sub(16) as usize);
	if received < donor_through {
		let result = client
			.pull_journal(connector::request(
				p::JournalRequest {
					producer_site_id: remote.as_bytes().to_vec(),
					journal_epoch: donor_epoch.as_bytes().to_vec(),
					after_sequence: received,
					limit_events: event_limit as u32,
					limit_bytes: byte_limit as u32,
				},
				service,
			)?)
			.await
			.map_err(|_| StateError::Unavailable)?
			.into_inner();
		let batch = match result.result {
			Some(p::journal_result::Result::Batch(v)) => v,
			Some(p::journal_result::Result::Problem(v)) => return Err(problem(&v.code)),
			None => return Err(StateError::Peer("RECOVERY_EMPTY_JOURNAL_RESULT")),
		};
		if batch.events.is_empty() {
			return Err(StateError::Peer("RECOVERY_JOURNAL_UNAVAILABLE"));
		}
		let result = p::receive::recovery(&scoped, service.context, remote, &batch, service.absence, &permit).await?;
		if let Some(p::batch_result::Result::Problem(v)) = result.result {
			return Err(problem(&v.code));
		}
	}
	p::apply::recovery(&scoped, service.context, &worker.management.keyring, remote, &permit).await?;
	let ack = heartbeat(&mut client, service, epoch, published).await?;
	let (sent, _) = remote_position(pool, remote, published, &ack).await?;
	let barrier = counter(&progress, "localEnqueueBarrier")?.ok_or(StateError::Configuration)? as i64;
	let db = pool.get().await?;
	let row=db.query_one("SELECT EXISTS(SELECT 1 FROM outbox_event WHERE payload_format='protobuf_event_v1' AND enqueue_order<=$1 AND publication_seq IS NULL),COALESCE(max(publication_seq) FILTER(WHERE enqueue_order<=$1),0)::bigint FROM outbox_event WHERE payload_format='protobuf_event_v1'", &[&barrier]).await?;
	let unpublished: bool = row.get(0);
	let local_through = row.get::<_, i64>(1) as u64;
	drop(db);
	if sent < local_through {
		let result = p::journal::pull(&scoped, epoch, sent, event_limit, byte_limit).await?;
		let batch = match result.result {
			Some(p::journal_result::Result::Batch(v)) => v,
			Some(p::journal_result::Result::Problem(v)) => return Err(problem(&v.code)),
			None => return Err(StateError::Peer("RECOVERY_EMPTY_JOURNAL_RESULT")),
		};
		let result = client
			.recovery_control(connector::request(
				p::RecoveryControlRequest {
					installation_id: service.context.installation.as_bytes().to_vec(),
					sender_site_id: service.context.site.as_bytes().to_vec(),
					recovery_operation_id: lease.id.as_bytes().to_vec(),
					grant_id: grant.as_bytes().to_vec(),
					snapshot_id: manifest.as_ref().map(|m| m.snapshot_id.clone()).unwrap_or_default(),
					decision_generation: lease.decision_generation as u64,
					recipient_generation: generation as u64,
					manifest_sha256: manifest.as_ref().map(|m| m.manifest_sha256.clone()).unwrap_or_default(),
					known_journal_epoch: if journal_only { donor_epoch.as_bytes().to_vec() } else { Vec::new() },
					recovery_batch: Some(batch),
					recipient_journal_epoch: epoch.as_bytes().to_vec(),
					..Default::default()
				},
				service,
			)?)
			.await
			.map_err(|_| StateError::Unavailable)?
			.into_inner();
		match result.batch_result.and_then(|v| v.result) {
			Some(p::batch_result::Result::Ack(_)) => {}
			Some(p::batch_result::Result::Problem(v)) => return Err(problem(&v.code)),
			None => return Err(StateError::Peer("RECOVERY_EMPTY_BATCH_RESULT")),
		}
	}
	let ack = heartbeat(&mut client, service, epoch, published).await?;
	let (_, remote_applied) = remote_position(pool, remote, published, &ack).await?;
	save_raw_ack(&scoped, lease, remote, epoch, &ack).await?;
	let (_, _, received, applied) = local_position(&scoped, remote).await?;
	progress["localThrough"] = serde_json::json!(local_through.to_string());
	progress["donorReceivedThrough"] = serde_json::json!(received.to_string());
	progress["donorAppliedThrough"] = serde_json::json!(applied.to_string());
	progress["remoteAppliedThrough"] = serde_json::json!(remote_applied.to_string());
	let ready = !unpublished && received >= donor_through && applied >= donor_through && remote_applied >= local_through;
	let next = if !ready {
		"catchup"
	} else if final_pass {
		"checkpoint"
	} else if journal_only {
		progress["journalThrough"] = serde_json::json!(donor_through.to_string());
		"reconcile"
	} else {
		"switch"
	};
	operations::advance(pool, lease, next, &progress).await?;
	if ready {
		operations::release(pool, lease).await
	} else {
		operations::defer(pool, lease, "RECOVERY_WAITING_DEPENDENCIES", std::time::Duration::from_secs(1)).await
	}
}

pub(super) async fn switch(worker: &Worker, lease: &Lease) -> Result<()> {
	let pool = &worker.management.recovery_pool;
	let known:bool=pool.get().await?.query_one("SELECT EXISTS(SELECT 1 FROM hydra.projection_generation g JOIN hydra.projection_fork f USING(generation) JOIN hydra.projection_state s ON s.active_generation=g.generation WHERE g.recovery_operation_id=$1 AND f.source_generation=$2 AND f.phase='complete' AND g.state='active')", &[&lease.id,&lease.expected_generation]).await?.get(0);
	if !known {
		let candidate = Candidate::begin(pool, lease.expected_generation, lease.id, lease.worker).await?;
		let context = worker.management.peer_context.ok_or(StateError::PeerBootstrapRequired)?;
		super::overlay::catch_up(pool, context, &worker.management.keyring, &candidate).await?;
		super::overlay::activate(pool, context, &worker.management.keyring, &candidate).await?;
	}
	operations::advance(pool, lease, "reconcile", &lease.progress).await?;
	operations::release(pool, lease).await
}
