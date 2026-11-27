use super::{identity::authenticated, journal::Context, replication_server::Replication, *};
use crate::state::database::Pool;
use crate::{
	runtime::config::PeerConfig,
	state::{Result, StateError},
};
use std::time::Duration;
use tonic::{Request, Response, Status};
use uuid::Uuid;

#[derive(Clone)]
pub struct Service {
	pub context: Context,
	pub config: PeerConfig,
	pub pool: Pool,
	pub absence: Duration,
	pub recovery: crate::state::recovery::Guard,
	pub keyring: std::sync::Arc<crate::security::KeyRing>,
}
pub fn status(error: StateError) -> Status {
	eprintln!("{}", serde_json::json!({"event":"peer_state_rejected","reason":error.to_string()}));
	match error {
		StateError::Peer(code) => Status::failed_precondition(code),
		_ => Status::unavailable("PEER_STATE_UNAVAILABLE"),
	}
}
fn id(value: &[u8]) -> std::result::Result<Uuid, Status> {
	wire::uuid(value).map_err(|_| Status::invalid_argument("UUID_REQUIRED"))
}
impl Service {
	async fn check_caller(&self, caller: Uuid) -> std::result::Result<(), Status> {
		let db = self.pool.get().await.map_err(|_| Status::unavailable("PEER_STATE_UNAVAILABLE"))?;
		let active: bool = db
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM hydra.site s JOIN peer_state p ON p.remote_site_id=s.id WHERE s.id=$1 AND NOT s.deleted)",
				&[&caller],
			)
			.await
			.map_err(|_| Status::unavailable("PEER_STATE_UNAVAILABLE"))?
			.get(0);
		if active { Ok(()) } else { Err(Status::permission_denied("PEER_RETIRED")) }
	}
	async fn check(&self) -> std::result::Result<(), Status> {
		if !self.recovery.permits_background() {
			return Err(Status::unavailable("LOCAL_RECOVERY_REQUIRED"));
		}
		Ok(())
	}
	async fn seen(&self, sender: Uuid, epoch: Uuid) -> Result<(String, String, i64, i64)> {
		let mut db = self.pool.get().await.map_err(|_| StateError::Unavailable)?;
		let tx = db.transaction().await?;
		let row=tx.query_one("SELECT mode,gate_reason,remote_epoch,received_seq::bigint,applied_seq::bigint,hydra.peer_absence_expired(last_seen,clock_timestamp(),$2) FROM peer_state WHERE remote_site_id=$1 FOR UPDATE",&[&sender,&i64::try_from(self.absence.as_millis()).map_err(|_|StateError::Configuration)?]).await?;
		let mut mode: String = row.get(0);
		let mut reason: Option<String> = row.get(1);
		let known: Option<Uuid> = row.get(2);
		if mode != "manual_rejoin_required" {
			if row.get::<_, bool>(5) {
				mode = "manual_rejoin_required".into();
				reason = Some("ABSENCE_THRESHOLD".into());
			} else if known.is_some_and(|known| known != epoch) {
				mode = "manual_rejoin_required".into();
				reason = Some("JOURNAL_EPOCH_MISMATCH".into());
			} else {
				mode = "connected".into();
			}
			tx.execute("UPDATE peer_state SET mode=$2,gate_reason=$3,remote_epoch=COALESCE(remote_epoch,$4),last_seen=CASE WHEN $2='manual_rejoin_required' THEN last_seen ELSE clock_timestamp() END WHERE remote_site_id=$1",&[&sender,&mode,&reason,&epoch]).await?;
		}
		crate::state::commit(tx).await?;
		Ok((mode, reason.unwrap_or_default(), row.get(3), row.get(4)))
	}
}
fn mode(value: &str) -> i32 {
	match value {
		"connected" => SiteMode::Connected as i32,
		"manual_rejoin_required" => SiteMode::ManualRejoinRequired as i32,
		_ => SiteMode::Autonomous as i32,
	}
}

#[tonic::async_trait]
impl Replication for Service {
	async fn hello(&self, request: Request<HelloRequest>) -> std::result::Result<Response<HelloResponse>, Status> {
		let auth = authenticated(&request)?;
		self.check_caller(auth.site).await?;
		let value = request.into_inner();
		if id(&value.installation_id)? != self.context.installation || id(&value.site_id)? != auth.site {
			return Err(Status::unauthenticated("PRODUCER_IDENTITY_MISMATCH"));
		}
		if value.min_protocol_version > wire::PROTOCOL_VERSION
			|| value.max_protocol_version < wire::PROTOCOL_VERSION
			|| value.min_protocol_version == 0
			|| value.last_received_sequence > i64::MAX as u64
		{
			return Err(Status::failed_precondition("PROTOCOL_V3_REQUIRED"));
		}
		let (state, _, _, _) = self.seen(auth.site, id(&value.journal_epoch)?).await.map_err(status)?;
		let db = self.pool.get().await.map_err(|_| Status::unavailable("PEER_STATE_UNAVAILABLE"))?;
		let primary = super::primary::current(&**db, self.context.primary).await.map_err(status)?;
		let assignment = super::primary::clock(&**db, self.context.primary).await.map_err(status)?;
		let row = db
			.query_one(
				"SELECT s.epoch,s.last_sequence::bigint,GREATEST(COALESCE((SELECT min(sequence) FROM published_event),1),COALESCE((SELECT f.retained_floor FROM hydra.journal_floor f JOIN peer_local_state l ON l.site_id=f.producer_site WHERE f.epoch=s.epoch),1))::bigint FROM publication_state s",
				&[],
			)
			.await
			.map_err(|_| Status::unavailable("PEER_STATE_UNAVAILABLE"))?;
		Ok(Response::new(HelloResponse {
			installation_id: self.context.installation.as_bytes().to_vec(),
			site_id: self.context.site.as_bytes().to_vec(),
			selected_protocol_version: wire::PROTOCOL_VERSION,
			journal_epoch: row.get::<_, Uuid>(0).as_bytes().to_vec(),
			oldest_retained_sequence: row.get::<_, i64>(2) as u64,
			published_through: row.get::<_, i64>(1) as u64,
			max_event_bytes: self.config.max_event_bytes as u32,
			max_batch_bytes: self.config.max_message_bytes as u32,
			max_batch_events: self.config.batch_events as u32,
			mode: mode(&state),
			primary_site_id: primary.as_bytes().to_vec(),
			primary_assignment_clock: Some(assignment),
		}))
	}
	async fn heartbeat(&self, request: Request<HeartbeatRequest>) -> std::result::Result<Response<HeartbeatResponse>, Status> {
		let auth = authenticated(&request)?;
		self.check_caller(auth.site).await?;
		let value = request.into_inner();
		if id(&value.installation_id)? != self.context.installation || id(&value.sender_site_id)? != auth.site || value.published_through > i64::MAX as u64 {
			return Err(Status::invalid_argument("HEARTBEAT_IDENTITY_OR_COUNTER"));
		}
		let epoch = id(&value.journal_epoch)?;
		let (state, reason, received, applied) = self.seen(auth.site, epoch).await.map_err(status)?;
		let db = self.pool.get().await.map_err(status)?;
		let checkpoint = crate::recovery::frontier::checkpoint(&**db, auth.site, epoch).await.map_err(status)?;
		Ok(Response::new(HeartbeatResponse {
			mode: mode(&state),
			accepted_epoch: epoch.as_bytes().to_vec(),
			durable_received_through: received as u64,
			applied_through: applied as u64,
			gate_reason: reason,
			checkpoint,
		}))
	}
	async fn notify_in_flight(&self, request: Request<InFlightNotice>) -> std::result::Result<Response<NoticeAccepted>, Status> {
		let auth = authenticated(&request)?;
		self.check_caller(auth.site).await?;
		self.check().await?;
		let value = request.into_inner();
		if id(&value.site_id)? != auth.site
			|| value.object_key.is_empty()
			|| value.object_key.len() > 1024
			|| value.generation > i64::MAX as u64
			|| value.ttl_ms == 0
			|| value.ttl_ms > 60000
		{
			return Err(Status::invalid_argument("INFLIGHT_NOTICE_INVALID"));
		}
		let operation = id(&value.operation_id)?;
		let bucket = id(&value.bucket_id)?;
		let policy = id(&value.policy_revision)?;
		let db = self.pool.get().await.map_err(|_| Status::unavailable("PEER_STATE_UNAVAILABLE"))?;
		if value.finished {
			db.execute(
				"DELETE FROM peer_inflight WHERE producer_site=$1 AND operation_id=$2 AND generation<=$3",
				&[&auth.site, &operation, &(value.generation as i64)],
			)
			.await
			.map_err(|_| Status::unavailable("PEER_STATE_UNAVAILABLE"))?;
		} else {
			db.execute("INSERT INTO peer_inflight(producer_site,operation_id,bucket_id,key_bytes,generation,expires_at,policy_revision) SELECT $1,$2,$3,$4,$5,clock_timestamp()+($6::bigint*interval '1 millisecond'),$7 WHERE NOT EXISTS(SELECT 1 FROM revision_origin_operation WHERE producer_site=$1 AND operation_id=$2) ON CONFLICT(producer_site,operation_id) DO UPDATE SET generation=excluded.generation,expires_at=excluded.expires_at WHERE peer_inflight.generation<=excluded.generation",&[&auth.site,&operation,&bucket,&value.object_key,&(value.generation as i64),&(value.ttl_ms as i64),&policy]).await.map_err(|_|Status::unavailable("PEER_STATE_UNAVAILABLE"))?;
		}
		db.execute("DELETE FROM peer_inflight WHERE (producer_site,operation_id) IN (SELECT producer_site,operation_id FROM peer_inflight WHERE expires_at<=clock_timestamp() ORDER BY expires_at LIMIT 1000)",&[]).await.map_err(|_|Status::unavailable("PEER_STATE_UNAVAILABLE"))?;
		Ok(Response::new(NoticeAccepted { accepted: true }))
	}
	async fn push_batch(&self, request: Request<EventBatch>) -> std::result::Result<Response<BatchResult>, Status> {
		let auth = authenticated(&request)?;
		self.check_caller(auth.site).await?;
		self.check().await?;
		let value = request.into_inner();
		if value.events.len() > self.config.batch_events
			|| value
				.events
				.iter()
				.any(|raw| wire::decode_event(raw).is_ok_and(|(event, _)| event.payload_bytes.len() > self.config.max_event_bytes))
		{
			return Err(Status::resource_exhausted("PEER_BATCH_LIMIT"));
		}
		Ok(Response::new(
			receive::accept(&self.pool, self.context, auth.site, &value, self.absence)
				.await
				.map_err(status)?,
		))
	}
	async fn pull_journal(&self, request: Request<JournalRequest>) -> std::result::Result<Response<JournalResult>, Status> {
		let _auth = authenticated(&request)?;
		self.check_caller(_auth.site).await?;
		self.check().await?;
		let value = request.into_inner();
		if id(&value.producer_site_id)? != self.context.site {
			return Err(Status::permission_denied("ORIGIN_NOT_RELAYED"));
		}
		let result = journal::pull(
			&self.pool,
			id(&value.journal_epoch)?,
			value.after_sequence,
			(value.limit_events as usize).min(self.config.batch_events),
			(value.limit_bytes as usize).min(self.config.max_message_bytes.saturating_sub(16)),
		)
		.await
		.map_err(status)?;
		Ok(Response::new(result))
	}
	async fn get_snapshot_manifest(&self, request: Request<SnapshotRequest>) -> std::result::Result<Response<SnapshotManifest>, Status> {
		let auth = authenticated(&request)?;
		self.check_caller(auth.site).await?;
		self.check().await?;
		let value = request.into_inner();
		if id(&value.recipient_site_id)? != auth.site {
			return Err(Status::permission_denied("SNAPSHOT_RECIPIENT_MISMATCH"));
		}
		let manifest = crate::recovery::snapshot::grant::authorize(
			&self.pool,
			self.context,
			auth.site,
			id(&value.grant_id)?,
			id(&value.recovery_operation_id)?,
			id(&value.snapshot_id)?,
		)
		.await
		.map_err(status)?;
		Ok(Response::new(manifest))
	}
	type ReadSnapshotStream = tokio_stream::wrappers::ReceiverStream<std::result::Result<SnapshotChunk, Status>>;
	async fn read_snapshot(&self, request: Request<SnapshotReadRequest>) -> std::result::Result<Response<Self::ReadSnapshotStream>, Status> {
		let auth = authenticated(&request)?;
		self.check_caller(auth.site).await?;
		self.check().await?;
		let value = request.into_inner();
		if value.max_chunks == 0 || value.max_chunks > 8 {
			return Err(Status::invalid_argument("SNAPSHOT_WINDOW_LIMIT"));
		}
		let snapshot = id(&value.snapshot_id)?;
		let operation = id(&value.recovery_operation_id)?;
		let grant = id(&value.grant_id)?;
		let manifest = crate::recovery::snapshot::grant::authorize(&self.pool, self.context, auth.site, grant, operation, snapshot)
			.await
			.map_err(status)?;
		if value.first_chunk >= manifest.total_chunks {
			return Err(Status::out_of_range("SNAPSHOT_CHUNK_RANGE"));
		}
		let end = value.first_chunk.saturating_add(value.max_chunks).min(manifest.total_chunks);
		let (sender, receiver) = tokio::sync::mpsc::channel(1);
		let pool = self.pool.clone();
		let context = self.context;
		tokio::spawn(async move {
			let _reservation = auth.clone();
			for number in value.first_chunk..end {
				let result = async {
					crate::recovery::snapshot::grant::authorize(&pool, context, auth.site, grant, operation, snapshot).await?;
					crate::recovery::snapshot::read_chunk(&pool, snapshot, number)
						.await?
						.ok_or(StateError::Peer("SNAPSHOT_CHUNK_MISSING"))
				}
				.await
				.map_err(status);
				let failed = result.is_err();
				if sender.send(result).await.is_err() || failed {
					break;
				}
			}
		});
		Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(receiver)))
	}
	async fn recovery_control(&self, request: Request<RecoveryControlRequest>) -> std::result::Result<Response<RecoveryControlResponse>, Status> {
		let auth = authenticated(&request)?;
		self.check_caller(auth.site).await?;
		self.check().await?;
		if request.get_ref().request_snapshot || request.get_ref().request_journal {
			return crate::recovery::peer_control::offer(&self.pool, self.context, auth.site, request.get_ref())
				.await
				.map(Response::new)
				.map_err(status);
		}
		if request.get_ref().recovery_batch.is_some() {
			return crate::recovery::peer_control::push(&self.pool, self.context, auth.site, request.get_ref(), self.absence, &self.keyring)
				.await
				.map(Response::new)
				.map_err(status);
		}
		if !request.get_ref().known_journal_epoch.is_empty() {
			return crate::recovery::journal_grant::control(&self.pool, self.context, auth.site, request.get_ref(), self.absence, &self.keyring)
				.await
				.map(Response::new)
				.map_err(status);
		}
		Ok(Response::new(
			crate::recovery::snapshot::grant::checkpoint(&self.pool, self.context, auth.site, &request.into_inner())
				.await
				.map_err(status)?,
		))
	}
}

pub async fn serve(
	listener: tokio::net::TcpListener,
	service: Service,
	gate: identity::Gate,
	mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
	use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
	let cert = std::fs::read(&service.config.cert_path)?;
	let key = std::fs::read(&service.config.key_path)?;
	let ca = std::fs::read(&service.config.ca_cert_path)?;
	let _ = rustls::crypto::ring::default_provider().install_default();
	let tls = ServerTlsConfig::new()
		.identity(Identity::from_pem(cert, key))
		.client_ca_root(Certificate::from_pem(ca));
	let limit = service.config.max_message_bytes;
	let deadline = service.config.rpc_timeout;
	let server = replication_server::ReplicationServer::new(service)
		.max_decoding_message_size(limit)
		.max_encoding_message_size(limit);
	let service = tonic::service::interceptor::InterceptedService::new(server, move |request| gate.intercept(request));
	Server::builder()
		.timeout(deadline)
		.tls_config(tls)
		.map_err(std::io::Error::other)?
		.max_concurrent_streams(Some(2))
		.add_service(service)
		.serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(listener), async move {
			let _ = shutdown.changed().await;
		})
		.await
		.map_err(std::io::Error::other)
}
