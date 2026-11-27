use crate::{
	replication::{SnapshotChunk, SnapshotManifest, journal::Context},
	state::{Result, StateError, database::Pool},
};
use std::time::Duration;
use uuid::Uuid;
pub mod codec;
mod control;
mod events;
mod export;
pub mod grant;
pub mod import;
pub mod maintenance;
mod native;
mod seal;
mod store;
mod verify;

#[derive(Clone)]
pub struct Limits {
	pub staging_bytes: i64,
	pub chunk_bytes: usize,
	pub export_timeout: Duration,
}
impl Default for Limits {
	fn default() -> Self {
		Self {
			staging_bytes: 512 * 1024 * 1024,
			chunk_bytes: 512 * 1024,
			export_timeout: Duration::from_secs(600),
		}
	}
}
pub struct ExportRequest {
	pub context: Context,
	pub operation: Uuid,
	pub recipient: Uuid,
	pub worker: Uuid,
	pub limits: Limits,
}
pub async fn export(pool: &Pool, request: &ExportRequest) -> Result<SnapshotManifest> {
	use tokio_postgres::IsolationLevel;
	let work = async {
		let mut db = pool.get().await?;
		let generation = db.projection_generation().ok_or(StateError::Configuration)?;
		let tx = db
			.build_transaction()
			.isolation_level(IsolationLevel::RepeatableRead)
			.read_only(true)
			.start()
			.await?;
		tx.batch_execute("SET LOCAL idle_in_transaction_session_timeout='10min'").await?;
		let manifest = export_view(&tx, pool, request, generation).await?;
		tx.commit().await?;
		Ok(manifest)
	};
	match tokio::time::timeout(request.limits.export_timeout, work).await {
		Ok(result) => result,
		Err(_) => {
			// The MVCC transaction was dropped. Invalidate it without waiting for the
			// cleanup resource lock; a committed immutable manifest is still usable.
			let resolve = async {
				let db = pool.get().await?;
				db.execute("UPDATE hydra.snapshot_manifest SET lifecycle='failed',safe_error='SNAPSHOT_EXPORT_TIMEOUT',lease_until=NULL WHERE direction='export' AND recovery_operation_id=$1 AND owner_instance=$2 AND site_id=$3 AND lifecycle='building'", &[&request.operation,&request.worker,&request.context.site]).await?;
				let known=db.query_opt("SELECT manifest_bytes FROM hydra.snapshot_manifest WHERE direction='export' AND recovery_operation_id=$1 AND owner_instance=$2 AND site_id=$3 AND lifecycle='complete' ORDER BY created_at DESC LIMIT 1", &[&request.operation,&request.worker,&request.context.site]).await?;
				use prost::Message;
				known
					.map(|r| SnapshotManifest::decode(r.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_MANIFEST_FORMAT")))
					.transpose()
			};
			match tokio::time::timeout(Duration::from_secs(2), resolve).await {
				Ok(Ok(Some(manifest))) => Ok(manifest),
				_ => Err(StateError::Peer("SNAPSHOT_EXPORT_TIMEOUT")),
			}
		}
	}
}
pub async fn export_view(reader: &tokio_postgres::Transaction<'_>, writer: &Pool, request: &ExportRequest, generation: i64) -> Result<SnapshotManifest> {
	export::view(reader, writer, request, generation).await
}
pub async fn read_chunk(pool: &Pool, snapshot: Uuid, number: u32) -> Result<Option<SnapshotChunk>> {
	use prost::Message;
	let number = i32::try_from(number).map_err(|_| StateError::Configuration)?;
	let db = pool.get().await?;
	let row=db.query_opt("SELECT c.canonical_bytes FROM hydra.snapshot_chunk c JOIN hydra.snapshot_manifest m ON m.id=c.snapshot_id WHERE c.snapshot_id=$1 AND c.number=$2 AND m.lifecycle='complete'", &[&snapshot,&number]).await?;
	row.map(|r| SnapshotChunk::decode(r.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_CHUNK_FORMAT")))
		.transpose()
}
