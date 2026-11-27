use super::{replication_client::ReplicationClient, service::Service, *};
use crate::state::database::Pool;
use crate::{
	management::Management,
	runtime::config::PeerSite,
	state::{Result, StateError},
};
use std::{sync::Arc, time::Duration};
use tonic::{
	Request,
	transport::{Channel, ClientTlsConfig, Endpoint, Identity},
};
use uuid::Uuid;

pub async fn claim(pool: &Pool, remote: Uuid, owner: Uuid, lease: Duration) -> Result<Option<i64>> {
	let db = pool.get().await.map_err(|_| StateError::Unavailable)?;
	Ok(db.query_opt("UPDATE peer_state SET connector_token=CASE WHEN connector_owner=$2 AND connector_until>clock_timestamp() THEN connector_token ELSE connector_token+1 END,connector_owner=$2,connector_until=clock_timestamp()+($3::bigint*interval '1 millisecond') WHERE remote_site_id=$1 AND mode<>'manual_rejoin_required' AND retry_at<=clock_timestamp() AND NOT EXISTS(SELECT 1 FROM hydra.recovery_operation WHERE remote_site=remote_site_id AND kind IN ('rejoin_snapshot','rejoin_journal') AND phase NOT IN ('complete','failed')) AND (connector_owner=$2 OR connector_until IS NULL OR connector_until<=clock_timestamp()) RETURNING connector_token::bigint",&[&remote,&owner,&i64::try_from(lease.as_millis()).map_err(|_|StateError::Configuration)?]).await?.map(|r|r.get(0)))
}
pub async fn ack(pool: &Pool, remote: Uuid, owner: Uuid, token: i64, epoch: Uuid, received: u64, applied: u64) -> Result<()> {
	acknowledge(
		pool,
		remote,
		owner,
		token,
		RemoteAck {
			epoch,
			received,
			applied,
			checkpoint: None,
		},
	)
	.await
	.map(|_| ())
}
pub struct RemoteAck<'a> {
	pub epoch: Uuid,
	pub received: u64,
	pub applied: u64,
	pub checkpoint: Option<&'a CheckpointFrontier>,
}
pub async fn acknowledge(pool: &Pool, remote: Uuid, owner: Uuid, token: i64, ack: RemoteAck<'_>) -> Result<(u64, u64)> {
	let RemoteAck {
		epoch,
		received,
		applied,
		checkpoint,
	} = ack;
	if received > i64::MAX as u64 || applied > received {
		return Err(StateError::Peer("REMOTE_ACK_BOUNDS"));
	}
	let mut db = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = db.transaction().await?;
	let updated=tx.execute("UPDATE peer_state p SET acked_seq=GREATEST(p.acked_seq,$5),remote_applied_seq=GREATEST(p.remote_applied_seq,$6),failures=0,retry_at=clock_timestamp() FROM publication_state s WHERE p.remote_site_id=$1 AND p.connector_owner=$2 AND p.connector_token=$3 AND p.connector_until>clock_timestamp() AND s.epoch=$4 AND s.last_sequence>=$5",&[&remote,&owner,&token,&epoch,&(received as i64),&(applied as i64)]).await?;
	if updated != 1 {
		return Err(StateError::StaleLease);
	}
	let position = if let Some(cp) = checkpoint {
		let proof = match crate::recovery::frontier::remote::verify(&*tx, remote, epoch, cp).await {
			Ok(proof) => proof,
			Err(StateError::Peer(code)) => {
				tx.rollback().await?;
				drop(db);
				manual(pool, remote, owner, token, code).await?;
				return Err(StateError::Peer(code));
			}
			Err(error) => return Err(error),
		};
		crate::recovery::frontier::remote::save(&tx, &proof).await?;
		(received.max(cp.segment_received_through), applied.max(cp.segment_applied_through))
	} else {
		(received, applied)
	};
	tx.commit().await?;
	Ok(position)
}
pub async fn manual(pool: &Pool, remote: Uuid, owner: Uuid, token: i64, reason: &str) -> Result<()> {
	let reason = if reason.len() <= 64 && !reason.is_empty() && reason.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_') {
		reason
	} else {
		"REMOTE_JOURNAL_PROBLEM"
	};
	let db = pool.get().await.map_err(|_| StateError::Unavailable)?;
	db.execute("UPDATE peer_state SET mode='manual_rejoin_required',gate_reason=$4,gate_revision=gate_revision+1 WHERE remote_site_id=$1 AND connector_owner=$2 AND connector_token=$3 AND connector_until>clock_timestamp()",&[&remote,&owner,&token,&reason]).await?;
	Ok(())
}
pub(crate) fn request<T>(value: T, service: &Service) -> Result<Request<T>> {
	let mut request = Request::new(value);
	request.set_timeout(service.config.rpc_timeout);
	request.metadata_mut().insert(
		"x-s3-hydra-site-id",
		service.context.site.to_string().parse().map_err(|_| StateError::Configuration)?,
	);
	Ok(request)
}
pub async fn connect(service: &Service, site: &PeerSite) -> Result<ReplicationClient<Channel>> {
	let _ = rustls::crypto::ring::default_provider().install_default();
	let ca = std::fs::read(&service.config.ca_cert_path).map_err(|_| StateError::Configuration)?;
	let cert = std::fs::read(&service.config.cert_path).map_err(|_| StateError::Configuration)?;
	let key = std::fs::read(&service.config.key_path).map_err(|_| StateError::Configuration)?;
	let domain = identity::dns(service.context.installation, site.id);
	let verifier = tls::ExactServer::new(&ca, domain.clone()).map_err(|_| StateError::Configuration)?;
	let tls = ClientTlsConfig::new()
		.domain_name(domain)
		.identity(Identity::from_pem(cert, key))
		.timeout(service.config.connect_timeout);
	let channel = Endpoint::from_shared(site.endpoint.clone())
		.map_err(|_| StateError::Configuration)?
		.connect_timeout(service.config.connect_timeout)
		.timeout(service.config.rpc_timeout)
		.tls_config_with_verifier(tls, verifier)
		.map_err(|_| StateError::Configuration)?
		.connect()
		.await
		.map_err(|_| StateError::Unavailable)?;
	Ok(ReplicationClient::new(channel)
		.max_decoding_message_size(service.config.max_message_bytes)
		.max_encoding_message_size(service.config.max_message_bytes))
}
async fn exchange(service: &Service, remote: &PeerSite, owner: Uuid, token: i64, client: &mut ReplicationClient<Channel>) -> Result<bool> {
	let db = service.pool.get().await.map_err(|_| StateError::Unavailable)?;
	let row=db.query_one("SELECT s.epoch,s.last_sequence::bigint,p.remote_epoch,GREATEST(p.received_seq,COALESCE(t.received_through,0))::bigint FROM publication_state s CROSS JOIN peer_state p LEFT JOIN hydra.peer_transport_segment t ON t.producer_site=p.remote_site_id AND t.epoch=p.remote_epoch AND t.generation=current_setting('hydra.projection_generation')::bigint WHERE p.remote_site_id=$1 AND p.connector_owner=$2 AND p.connector_token=$3 AND p.connector_until>clock_timestamp()",&[&remote.id,&owner,&token]).await?;
	let epoch: Uuid = row.get(0);
	let published: i64 = row.get(1);
	let received: i64 = row.get(3);
	drop(db);
	let hello = client
		.hello(request(
			HelloRequest {
				installation_id: service.context.installation.as_bytes().to_vec(),
				site_id: service.context.site.as_bytes().to_vec(),
				min_protocol_version: wire::PROTOCOL_VERSION,
				max_protocol_version: wire::PROTOCOL_VERSION,
				journal_epoch: epoch.as_bytes().to_vec(),
				last_received_sequence: received as u64,
			},
			service,
		)?)
		.await
		.map_err(|_| StateError::Unavailable)?
		.into_inner();
	if hello.installation_id != service.context.installation.as_bytes()
		|| hello.site_id != remote.id.as_bytes()
		|| wire::uuid(&hello.primary_site_id).is_err()
		|| hello.selected_protocol_version != wire::PROTOCOL_VERSION
	{
		return Err(StateError::Peer("HELLO_IDENTITY_OR_SCHEMA"));
	}
	if hello.mode == SiteMode::ManualRejoinRequired as i32 {
		manual(&service.pool, remote.id, owner, token, "REMOTE_MANUAL_GATE").await?;
		return Ok(false);
	}
	let remote_epoch = wire::uuid(&hello.journal_epoch).map_err(|_| StateError::Peer("REMOTE_EPOCH_INVALID"))?;
	// Heartbeat is a snapshot, not proof of rollback. Pull challenges our known
	// received prefix against a fresh remote publication transaction.
	let pulled = client
		.pull_journal(request(
			JournalRequest {
				producer_site_id: remote.id.as_bytes().to_vec(),
				journal_epoch: remote_epoch.as_bytes().to_vec(),
				after_sequence: received as u64,
				limit_events: service.config.batch_events as u32,
				limit_bytes: (service.config.max_message_bytes - 16) as u32,
			},
			service,
		)?)
		.await
		.map_err(|_| StateError::Unavailable)?
		.into_inner();
	let mut changed = false;
	match pulled.result {
		Some(journal_result::Result::Batch(batch)) => {
			changed = !batch.events.is_empty();
			if changed {
				let result = receive::accept(&service.pool, service.context, remote.id, &batch, service.absence).await?;
				if let Some(batch_result::Result::Problem(problem)) = result.result
					&& problem.code != "OUT_OF_ORDER_RETRY"
				{
					manual(&service.pool, remote.id, owner, token, &problem.code).await?;
					return Ok(false);
				}
			}
		}
		Some(journal_result::Result::Problem(problem)) => {
			if problem.code != "OUT_OF_ORDER_RETRY" {
				manual(&service.pool, remote.id, owner, token, &problem.code).await?;
				return Ok(false);
			}
		}
		None => return Err(StateError::Peer("EMPTY_JOURNAL_RESULT")),
	}
	let heartbeat = client
		.heartbeat(request(
			HeartbeatRequest {
				installation_id: service.context.installation.as_bytes().to_vec(),
				sender_site_id: service.context.site.as_bytes().to_vec(),
				journal_epoch: epoch.as_bytes().to_vec(),
				published_through: published as u64,
				observed_clock: None,
			},
			service,
		)?)
		.await
		.map_err(|_| StateError::Unavailable)?
		.into_inner();
	if heartbeat.accepted_epoch != epoch.as_bytes() {
		return Err(StateError::Peer("REMOTE_ACK_EPOCH"));
	}
	let (sent, _) = acknowledge(
		&service.pool,
		remote.id,
		owner,
		token,
		RemoteAck {
			epoch,
			received: heartbeat.durable_received_through,
			applied: heartbeat.applied_through,
			checkpoint: heartbeat.checkpoint.as_ref(),
		},
	)
	.await?;
	if sent < published as u64 {
		let limit = service.config.batch_events.min(hello.max_batch_events as usize);
		let bytes = (service.config.max_message_bytes - 16).min(hello.max_batch_bytes.saturating_sub(16) as usize);
		if hello.max_event_bytes < service.config.max_event_bytes as u32 {
			return Err(StateError::Peer("PEER_LIMIT_INCOMPATIBLE"));
		}
		let pulled = journal::pull(&service.pool, epoch, sent, limit, bytes).await?;
		let Some(journal_result::Result::Batch(batch)) = pulled.result else {
			return Err(StateError::Peer("LOCAL_JOURNAL_UNAVAILABLE"));
		};
		let result = client
			.push_batch(request(batch, service)?)
			.await
			.map_err(|_| StateError::Unavailable)?
			.into_inner();
		match result.result {
			Some(batch_result::Result::Ack(value)) => {
				if value.journal_epoch != epoch.as_bytes() {
					return Err(StateError::Peer("REMOTE_ACK_EPOCH"));
				}
				acknowledge(
					&service.pool,
					remote.id,
					owner,
					token,
					RemoteAck {
						epoch,
						received: value.durable_received_through,
						applied: value.applied_through,
						checkpoint: value.checkpoint.as_ref(),
					},
				)
				.await?;
				changed = true;
			}
			Some(batch_result::Result::Problem(problem)) => {
				if problem.code != "OUT_OF_ORDER_RETRY" {
					manual(&service.pool, remote.id, owner, token, &problem.code).await?;
				}
			}
			None => return Err(StateError::Peer("EMPTY_BATCH_RESULT")),
		}
	}
	Ok(changed)
}
fn delay(failures: u32) -> Duration {
	let base = 100u64.saturating_mul(1u64 << failures.min(9)).min(30000);
	let mut entropy = [0; 2];
	let _ = getrandom::fill(&mut entropy);
	Duration::from_millis((base / 2 + u64::from(u16::from_be_bytes(entropy)) % (base / 2 + 1)).min(30000))
}

struct Renewal(tokio::task::JoinHandle<()>);
impl Drop for Renewal {
	fn drop(&mut self) {
		self.0.abort();
	}
}
fn renew(service: &Service, remote: Uuid, owner: Uuid, token: i64) -> Renewal {
	let pool = service.pool.clone();
	let interval = service.config.connector_renewal;
	let ttl = service.config.connector_lease.as_millis() as i64;
	Renewal(tokio::spawn(async move {
		loop {
			tokio::time::sleep(interval).await;
			let result=async {let db=pool.get().await.map_err(|_|StateError::Unavailable)?;db.execute("UPDATE peer_state SET connector_until=clock_timestamp()+($4::bigint*interval '1 millisecond') WHERE remote_site_id=$1 AND connector_owner=$2 AND connector_token=$3 AND connector_until>clock_timestamp() AND mode<>'manual_rejoin_required'",&[&remote,&owner,&token,&ttl]).await.map_err(StateError::from)}.await;
			if !matches!(result, Ok(1)) {
				break;
			}
		}
	}))
}

pub async fn run(
	service: Service,
	remote: PeerSite,
	owner: Uuid,
	gate: identity::Gate,
	wake: Arc<tokio::sync::Notify>,
	mut stopping: tokio::sync::watch::Receiver<bool>,
) {
	let mut client = None;
	let mut failures: u32 = 0;
	let mut hint_after = None;
	let mut next_hint = tokio::time::Instant::now();
	loop {
		if *stopping.borrow() {
			break;
		}
		let mut claimed = None;
		let result: Result<bool> = async {
			if !service.recovery.permits_background() {
				return Ok(false);
			}
			let Some(token) = claim(&service.pool, remote.id, owner, service.config.connector_lease).await? else {
				return Ok(false);
			};
			claimed = Some(token);
			let _renewal = renew(&service, remote.id, owner, token);
			let _rpc = gate.rpc.clone().try_acquire_owned().map_err(|_| StateError::Unavailable)?;
			let _memory = gate.memory.clone().try_acquire_many_owned(16777216).map_err(|_| StateError::Unavailable)?;
			if client.is_none() {
				client = Some(connect(&service, &remote).await?);
			}
			let changed = exchange(&service, &remote, owner, token, client.as_mut().expect("connected")).await?;
			if tokio::time::Instant::now() >= next_hint {
				next_hint = tokio::time::Instant::now() + service.config.hint_refresh;
				let _ = super::hints::refresh(&service, client.as_mut().expect("connected"), &mut hint_after).await;
			}
			Ok(changed)
		}
		.await;
		let wait = match result {
			Ok(true) => {
				failures = 0;
				continue;
			}
			Ok(false) => {
				failures = 0;
				service.config.heartbeat_interval
			}
			Err(_) => {
				client = None;
				failures = failures.saturating_add(1);
				let wait = delay(failures);
				if let Some(token) = claimed
					&& let Ok(db) = service.pool.get().await
				{
					let _=db.execute("UPDATE peer_state SET failures=LEAST(failures+1,1000000),retry_at=clock_timestamp()+($4::bigint*interval '1 millisecond'),mode=CASE WHEN mode='manual_rejoin_required' THEN mode ELSE 'autonomous' END WHERE remote_site_id=$1 AND connector_owner=$2 AND connector_token=$3 AND connector_until>clock_timestamp()",&[&remote.id,&owner,&token,&(wait.as_millis() as i64)]).await;
				}
				wait
			}
		};
		tokio::select! {_=stopping.changed()=>break,_=wake.notified()=>{},_=tokio::time::sleep(wait)=>{}}
	}
}

pub async fn publish_apply(
	service: Service,
	management: Arc<Management>,
	gate: identity::Gate,
	wake: Arc<tokio::sync::Notify>,
	mut stopping: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
	loop {
		if *stopping.borrow() {
			break;
		}
		let result = async {
			if !service.recovery.permits_background() {
				return Ok(false);
			}
			let _rpc = gate.rpc.clone().try_acquire_owned().map_err(|_| StateError::Unavailable)?;
			let _memory = gate.memory.clone().try_acquire_many_owned(16777216).map_err(|_| StateError::Unavailable)?;
			let published = journal::publish(&service.pool, service.config.batch_events as i64).await?;
			let applied = apply::pending_batch(&service.pool, service.context, &management.keyring).await?;
			super::resolution::pending(&service.pool, service.context).await?;
			super::policy_barrier::pending(&service.pool, service.context).await?;
			if !published.is_empty() || applied > 0 {
				wake.notify_waiters();
				return Ok(true);
			}
			Ok(false)
		}
		.await;
		if matches!(result, Ok::<_, StateError>(true)) {
			continue;
		}
		let wait = if let Ok(db) = service.pool.get().await {
			db.query_one("SELECT COALESCE(GREATEST(0,LEAST(30000,extract(epoch FROM min(lease_until)-clock_timestamp())*1000)),30000)::bigint FROM inbox_event WHERE state IN ('pending_dependency','pending_feature') AND lease_until IS NOT NULL AND sender_site=ANY(SELECT remote_site_id FROM peer_state WHERE mode<>'manual_rejoin_required')",&[]).await.ok().map(|r|Duration::from_millis(r.get::<_,i64>(0) as u64)).unwrap_or(Duration::from_secs(30))
		} else {
			Duration::from_secs(1)
		};
		tokio::select! {_=stopping.changed()=>break,_=wake.notified()=>{},_=tokio::time::sleep(wait.max(Duration::from_millis(100)))=>{}}
	}
	Ok(())
}
