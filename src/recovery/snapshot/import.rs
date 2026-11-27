use super::{Limits, codec, store::Writer, verify::Verify};
use crate::{
	replication::{SnapshotChunk, SnapshotManifest, journal::Context},
	security::KeyRing,
	state::{Result, StateError, database::Pool},
};
use prost::Message;
use uuid::Uuid;
pub struct ImportRequest {
	pub context: Context,
	pub donor: Uuid,
	pub operation: Uuid,
	pub worker: Uuid,
	pub limits: Limits,
}
pub struct Import {
	pub id: Uuid,
	pub worker: Uuid,
	pub token: i64,
}
impl Import {
	pub async fn begin(pool: &Pool, request: &ImportRequest, manifest: &SnapshotManifest) -> Result<Self> {
		codec::validate_manifest(manifest)?;
		if manifest.encoded_len() > crate::replication::wire::MAX_MESSAGE
			|| codec::manifest_hash(manifest)? != manifest.manifest_sha256
			|| manifest.installation_id != request.context.installation.as_bytes()
			|| manifest.source_site_id != request.donor.as_bytes()
			|| request.context.site == request.donor
			|| request.operation.is_nil()
			|| request.worker.is_nil()
			|| request.limits.staging_bytes <= 0
			|| manifest.metadata_bytes > request.limits.staging_bytes as u64
		{
			return Err(StateError::Peer("SNAPSHOT_IMPORT_CONTRACT"));
		}
		let mut db = pool.get().await?;
		let tx = db.transaction().await?;
		tx.query_one("SELECT pg_advisory_xact_lock(3829910791)", &[]).await?;
		if let Some(r) = tx
			.query_opt(
				"SELECT id,owner_instance,lease_token,manifest_bytes,lifecycle,lease_until>clock_timestamp() FROM hydra.snapshot_manifest WHERE direction='import' AND recovery_operation_id=$1 FOR UPDATE",
				&[&request.operation],
			)
			.await?
		{
			if r.get::<_, String>(4) == "retired" {
				return Err(StateError::Peer("SNAPSHOT_IMPORT_RETIRED"));
			}
			if r.get::<_, Vec<u8>>(3) != manifest.encode_to_vec() {
				return Err(StateError::Conflict);
			}
			let complete = r.get::<_,String>(4)=="complete";
			let live = r.get::<_,Option<bool>>(5).unwrap_or(false);
			if !complete && live && r.get::<_, Option<Uuid>>(1) != Some(request.worker) {
				return Err(StateError::StaleLease);
			}
			let token = if !complete && !live {
				tx.query_one("UPDATE hydra.snapshot_manifest SET owner_instance=$2,lease_token=lease_token+1,lease_until=clock_timestamp()+interval '30 seconds' WHERE id=$1 RETURNING lease_token", &[&r.get::<_,Uuid>(0), &request.worker]).await?.get(0)
			} else {r.get(2)};
			let imported = Self {
				id: r.get(0),
				worker: request.worker,
				token,
			};
			tx.commit().await?;
			return Ok(imported);
		}
		let id = Uuid::new_v4();
		let epoch = crate::replication::wire::uuid(&manifest.journal_epoch).map_err(|_| StateError::Configuration)?;
		let source_generation = i64::try_from(manifest.source_generation).map_err(|_| StateError::Configuration)?;
		tx.execute("INSERT INTO hydra.snapshot_manifest(id,site_id,epoch,barrier,schema_version,chunks,protected_frontier,lifecycle,direction,recovery_operation_id,recipient_site_id,owner_instance,lease_token,lease_until,source_generation,format_version,manifest_bytes) VALUES($1,$2,$3,$4,3,'{}','{}','building','import',$5,$6,$7,1,clock_timestamp()+interval '30 seconds',$8,2,$9)",&[&id,&request.donor,&epoch,&(manifest.barrier_sequence as i64),&request.operation,&request.context.site,&request.worker,&source_generation,&manifest.encode_to_vec()]).await?;
		tx.execute(
			"INSERT INTO hydra.snapshot_import_state(id,donor_snapshot,installation_id,recipient_site,capacity_bytes) VALUES($1,$2,$3,$4,$5)",
			&[
				&id,
				&Uuid::from_slice(&manifest.snapshot_id).map_err(|_| StateError::Configuration)?,
				&request.context.installation,
				&request.context.site,
				&request.limits.staging_bytes,
			],
		)
		.await?;
		tx.commit().await?;
		Ok(Self {
			id,
			worker: request.worker,
			token: 1,
		})
	}
	pub async fn claim(pool: &Pool, id: Uuid, worker: Uuid) -> Result<Self> {
		let db = pool.get().await?;
		let row=db.query_opt("UPDATE hydra.snapshot_manifest SET owner_instance=$2,lease_token=lease_token+1,lease_until=clock_timestamp()+interval '30 seconds' WHERE id=$1 AND direction='import' AND lifecycle='building' AND lease_until<=clock_timestamp() RETURNING lease_token",&[&id,&worker]).await?.ok_or(StateError::StaleLease)?;
		Ok(Self { id, worker, token: row.get(0) })
	}
	pub async fn accept(&self, pool: &Pool, chunk: &SnapshotChunk) -> Result<u32> {
		if chunk.encoded_len() > 512 * 1024 {
			return Err(StateError::Peer("SNAPSHOT_CHUNK_SIZE"));
		}
		let mut db = pool.get().await?;
		let tx = db.transaction().await?;
		tx.query_one("SELECT pg_advisory_xact_lock(3829910791)", &[]).await?;
		let r=tx.query_one("SELECT s.next_chunk,s.previous_chain,s.capacity_bytes,m.manifest_bytes FROM hydra.snapshot_import_state s JOIN hydra.snapshot_manifest m USING(id) WHERE s.id=$1 FOR UPDATE OF s",&[&self.id]).await?;
		let writer = Writer {
			pool,
			id: self.id,
			worker: self.worker,
			token: self.token,
			limit: r.get(2),
		};
		writer.lock(&tx).await?;
		let manifest = SnapshotManifest::decode(r.get::<_, Vec<u8>>(3).as_slice()).map_err(|_| StateError::Configuration)?;
		let next: i32 = r.get(0);
		if chunk.snapshot_id != manifest.snapshot_id || chunk.chunk_number >= manifest.total_chunks {
			return Err(StateError::Peer("SNAPSHOT_CHUNK_IDENTITY"));
		}
		if chunk.chunk_number < next as u32 {
			let raw: Vec<u8> = tx
				.query_one(
					"SELECT canonical_bytes FROM hydra.snapshot_chunk WHERE snapshot_id=$1 AND number=$2",
					&[&self.id, &(chunk.chunk_number as i32)],
				)
				.await?
				.get(0);
			return if raw == chunk.encode_to_vec() {
				Ok(next as u32)
			} else {
				Err(StateError::Peer("SNAPSHOT_CHUNK_EQUIVOCATION"))
			};
		}
		if chunk.chunk_number != next as u32 {
			return Err(StateError::Peer("SNAPSHOT_CHUNK_OUT_OF_ORDER"));
		}
		codec::verify_chunk(chunk, &r.get::<_, Vec<u8>>(1))?;
		writer.chunk_in(&tx, chunk).await?;
		let mut kinds = Vec::new();
		let mut origins = Vec::new();
		let mut ids = Vec::new();
		let mut fragments = Vec::new();
		for raw in &chunk.header_payloads {
			let h = crate::replication::SnapshotRecordHeader::decode(raw.as_slice()).map_err(|_| StateError::Configuration)?;
			kinds.push(h.record_type);
			origins.push(crate::replication::wire::uuid(&h.producer_site_id).map_err(|_| StateError::Configuration)?);
			ids.push(h.identity);
			fragments.push(h.fragment as i32);
		}
		let extra = chunk.header_payloads.iter().map(Vec::len).sum::<usize>() + chunk.record_payloads.iter().map(Vec::len).sum::<usize>();
		writer.charge(&tx, extra as i64).await?;
		tx.execute("INSERT INTO hydra.snapshot_staging_record(snapshot_id,record_type,producer_site,identity,fragment,header,payload) SELECT $1,t.* FROM unnest($2::int[],$3::uuid[],$4::bytea[],$5::int[],$6::bytea[],$7::bytea[]) t",&[&self.id,&kinds,&origins,&ids,&fragments,&chunk.header_payloads,&chunk.record_payloads]).await.map_err(super::store::identity_error)?;
		tx.execute(
			"UPDATE hydra.snapshot_import_state SET next_chunk=next_chunk+1,previous_chain=$2,received_records=received_records+$3,received_metadata_bytes=received_metadata_bytes+$4 WHERE id=$1",
			&[&self.id, &chunk.chain_sha256, &(chunk.record_payloads.len() as i64), &(extra as i64)],
		)
		.await?;
		tx.commit().await?;
		Ok(next as u32 + 1)
	}
	pub async fn finish(&self, pool: &Pool, keys: &KeyRing) -> Result<()> {
		let db = pool.get().await?;
		let row=db.query_one("SELECT m.manifest_bytes,m.lifecycle,s.next_chunk,s.capacity_bytes FROM hydra.snapshot_manifest m JOIN hydra.snapshot_import_state s USING(id) WHERE m.id=$1",&[&self.id]).await?;
		if row.get::<_, String>(1) == "complete" {
			return Ok(());
		}
		let manifest = SnapshotManifest::decode(row.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Configuration)?;
		if row.get::<_, i32>(2) as u32 != manifest.total_chunks {
			return Err(StateError::Peer("SNAPSHOT_INCOMPLETE"));
		}
		let limit: i64 = row.get(3);
		drop(db);
		let mut verify = Verify::default();
		for n in 0..manifest.total_chunks {
			let mut db = pool.get().await?;
			let tx = db.transaction().await?;
			let writer = Writer {
				pool,
				id: self.id,
				worker: self.worker,
				token: self.token,
				limit,
			};
			writer.lock(&tx).await?;
			let bytes: Vec<u8> = tx
				.query_one(
					"SELECT canonical_bytes FROM hydra.snapshot_chunk WHERE snapshot_id=$1 AND number=$2",
					&[&self.id, &(n as i32)],
				)
				.await?
				.get(0);
			tx.commit().await?;
			let chunk = SnapshotChunk::decode(bytes.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_CHUNK_FORMAT"))?;
			verify.chunk(&manifest, &chunk, Some(keys))?;
		}
		verify.finish(&manifest)?;
		let mut db = pool.get().await?;
		let tx = db.transaction().await?;
		let writer = Writer {
			pool,
			id: self.id,
			worker: self.worker,
			token: self.token,
			limit,
		};
		writer.lock(&tx).await?;
		tx.execute("UPDATE hydra.snapshot_import_state SET verified_at=clock_timestamp() WHERE id=$1", &[&self.id])
			.await?;
		tx.execute(
			"UPDATE hydra.snapshot_manifest SET lifecycle='complete',lease_until=NULL WHERE id=$1",
			&[&self.id],
		)
		.await?;
		tx.commit().await?;
		Ok(())
	}
}
