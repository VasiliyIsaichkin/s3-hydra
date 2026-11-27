use super::{
	operations::{self, Lease},
	snapshot::{
		Limits,
		import::{Import, ImportRequest},
	},
	worker::Worker,
};
use crate::{
	replication::{self as p, connector},
	state::{Result, StateError},
};

fn rpc_error(stage: &'static str, error: tonic::Status) -> StateError {
	eprintln!(
		"{}",
		serde_json::json!({"event":"recovery_peer_rpc_failed","stage":stage,"grpcCode":error.code().to_string()})
	);
	StateError::Unavailable
}

pub(super) async fn step(worker: &Worker, lease: &Lease) -> Result<()> {
	let service = worker.peer.as_ref().ok_or(StateError::PeerBootstrapRequired)?;
	let remote = lease.remote.ok_or(StateError::Configuration)?;
	let target = service.config.sites.iter().find(|s| s.id == remote).ok_or(StateError::Configuration)?;
	let epoch: uuid::Uuid = worker
		.management
		.recovery_pool
		.get()
		.await?
		.query_one("SELECT epoch FROM publication_state", &[])
		.await?
		.get(0);
	let mut client = connector::connect(service, target).await?;
	let offer = client
		.recovery_control(connector::request(
			p::RecoveryControlRequest {
				installation_id: service.context.installation.as_bytes().to_vec(),
				sender_site_id: service.context.site.as_bytes().to_vec(),
				recovery_operation_id: lease.id.as_bytes().to_vec(),
				decision_generation: lease.decision_generation as u64,
				request_snapshot: true,
				recipient_journal_epoch: epoch.as_bytes().to_vec(),
				..Default::default()
			},
			service,
		)?)
		.await
		.map_err(|error| rpc_error("offer", error))?
		.into_inner();
	let pool = &worker.management.recovery_pool;
	if offer.phase != "complete" {
		operations::advance(pool, lease, "offer", &lease.progress).await?;
		return operations::defer(pool, lease, "RECOVERY_AWAITING_EXPORT", std::time::Duration::from_millis(100)).await;
	}
	let parse = |raw: &[u8]| p::wire::uuid(raw).map_err(|_| StateError::Peer("RECOVERY_OFFER_RECEIPT"));
	let grant = parse(&offer.grant_id)?;
	let donor_snapshot = parse(&offer.snapshot_id)?;
	let manifest = client
		.get_snapshot_manifest(connector::request(
			p::SnapshotRequest {
				recovery_operation_id: lease.id.as_bytes().to_vec(),
				recipient_site_id: service.context.site.as_bytes().to_vec(),
				grant_id: grant.as_bytes().to_vec(),
				snapshot_id: donor_snapshot.as_bytes().to_vec(),
			},
			service,
		)?)
		.await
		.map_err(|error| rpc_error("manifest", error))?
		.into_inner();
	if manifest.snapshot_id != offer.snapshot_id {
		return Err(StateError::Peer("RECOVERY_OFFER_RECEIPT"));
	}
	let import = Import::begin(
		pool,
		&ImportRequest {
			context: service.context,
			donor: remote,
			operation: lease.id,
			worker: lease.worker,
			limits: Limits {
				staging_bytes: worker.management.recovery_options.staging_bytes,
				..Default::default()
			},
		},
		&manifest,
	)
	.await?;
	let next: i32 = pool
		.get()
		.await?
		.query_one("SELECT next_chunk FROM hydra.snapshot_import_state WHERE id=$1", &[&import.id])
		.await?
		.get(0);
	if (next as u32) < manifest.total_chunks {
		let count = 8u32.min(manifest.total_chunks - next as u32);
		let mut stream = client
			.read_snapshot(connector::request(
				p::SnapshotReadRequest {
					recovery_operation_id: lease.id.as_bytes().to_vec(),
					snapshot_id: manifest.snapshot_id.clone(),
					first_chunk: next as u32,
					max_chunks: count,
					grant_id: offer.grant_id.clone(),
				},
				service,
			)?)
			.await
			.map_err(|error| rpc_error("read", error))?
			.into_inner();
		for n in next as u32..next as u32 + count {
			let chunk = stream
				.message()
				.await
				.map_err(|error| rpc_error("chunk", error))?
				.ok_or(StateError::Peer("SNAPSHOT_STREAM_INCOMPLETE"))?;
			if chunk.chunk_number != n {
				return Err(StateError::Peer("SNAPSHOT_CHUNK_OUT_OF_ORDER"));
			}
			import.accept(pool, &chunk).await?;
		}
		if stream.message().await.map_err(|error| rpc_error("end", error))?.is_some() {
			return Err(StateError::Peer("SNAPSHOT_STREAM_EXCESS"));
		}
	}
	let db = pool.get().await?;
	let row = db
		.query_one(
			"SELECT next_chunk,received_records,received_metadata_bytes FROM hydra.snapshot_import_state WHERE id=$1",
			&[&import.id],
		)
		.await?;
	let next: i32 = row.get(0);
	let progress = serde_json::json!({"snapshotId":donor_snapshot,"importId":import.id,"grantId":grant,"completedCount":row.get::<_,i64>(1).to_string(),"completedBytes":row.get::<_,i64>(2).to_string(),"totalCount":manifest.record_count.to_string(),"totalBytes":manifest.metadata_bytes.to_string(),"transferredChunks":next.to_string()});
	drop(db);
	if next as u32 == manifest.total_chunks {
		operations::advance(pool, lease, "verify", &progress).await?;
		import.finish(pool, &worker.management.keyring).await?;
		operations::advance(pool, lease, "overlay", &progress).await?;
	} else {
		operations::advance(pool, lease, "transfer", &progress).await?;
	}
	operations::release(pool, lease).await
}
