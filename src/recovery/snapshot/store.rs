use super::{ExportRequest, codec};
use crate::{
	replication::{SnapshotChunk, SnapshotRecordHeader, wire},
	state::{Result, StateError, database::Pool},
};
use prost::Message;
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(super) struct Writer<'a> {
	pub pool: &'a Pool,
	pub id: Uuid,
	pub worker: Uuid,
	pub token: i64,
	pub limit: i64,
}
pub(super) struct Record {
	pub header: SnapshotRecordHeader,
	pub payload: Vec<u8>,
}

pub(super) fn identity_error(error: tokio_postgres::Error) -> StateError {
	if error
		.as_db_error()
		.and_then(|e| e.constraint())
		.is_some_and(|name| matches!(name, "snapshot_staging_global_event" | "snapshot_index_global_event"))
	{
		StateError::Peer("SNAPSHOT_EVENT_ID_CONFLICT")
	} else {
		error.into()
	}
}
impl Record {
	pub fn new(kind: i32, identity: Vec<u8>, producer: Uuid, epoch: Uuid, payload: Vec<u8>) -> Self {
		let hash = Sha256::digest(&payload).to_vec();
		Self {
			header: SnapshotRecordHeader {
				record_type: kind,
				identity,
				producer_site_id: producer.as_bytes().to_vec(),
				journal_epoch: epoch.as_bytes().to_vec(),
				payload_sha256: hash.clone(),
				whole_payload_sha256: hash,
				whole_payload_bytes: payload.len() as u64,
				fragments: 1,
				..Default::default()
			},
			payload,
		}
	}
}
impl<'a> Writer<'a> {
	pub async fn pin_base(&self, base: Uuid) -> Result<()> {
		let mut db = self.pool.get().await?;
		let tx = db.transaction().await?;
		self.lock(&tx).await?;
		let exists: bool = tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM hydra.snapshot_manifest WHERE id=$1 AND lifecycle='complete' FOR SHARE)",
				&[&base],
			)
			.await?
			.get(0);
		if !exists {
			return Err(StateError::Peer("SNAPSHOT_BASE_UNAVAILABLE"));
		}
		tx.execute(
			"INSERT INTO hydra.snapshot_pin(snapshot_id,kind,pin_id) VALUES($1,'export_base',$2) ON CONFLICT DO NOTHING",
			&[&base, &self.id],
		)
		.await?;
		tx.commit().await?;
		Ok(())
	}
	pub async fn begin(pool: &'a Pool, request: &ExportRequest, epoch: Uuid, barrier: i64, generation: i64) -> Result<Self> {
		let writer = Self {
			pool,
			id: Uuid::new_v4(),
			worker: request.worker,
			token: 1,
			limit: request.limits.staging_bytes,
		};
		let db = pool.get().await?;
		db.execute("INSERT INTO hydra.snapshot_manifest(id,site_id,epoch,barrier,schema_version,chunks,protected_frontier,lifecycle,recovery_operation_id,recipient_site_id,owner_instance,lease_token,lease_until,source_generation,format_version) VALUES($1,$2,$3,$4,3,'{}','{}','building',$5,$6,$7,1,clock_timestamp()+interval '30 seconds',$8,2)", &[&writer.id,&request.context.site,&epoch,&barrier,&request.operation,&request.recipient,&request.worker,&generation]).await?;
		Ok(writer)
	}
	pub async fn lock(&self, tx: &Transaction<'_>) -> Result<()> {
		tx.query_one("SELECT pg_advisory_xact_lock(3829910791)", &[]).await?;
		if tx.execute("UPDATE hydra.snapshot_manifest SET lease_until=clock_timestamp()+interval '30 seconds' WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lifecycle='building' AND lease_until>clock_timestamp()", &[&self.id,&self.worker,&self.token]).await?!=1 {return Err(StateError::StaleLease)}
		Ok(())
	}
	pub async fn charge(&self, tx: &Transaction<'_>, delta: i64) -> Result<()> {
		let total: i64 = tx
			.query_one("SELECT COALESCE(sum(retained_bytes),0)::bigint FROM hydra.snapshot_manifest", &[])
			.await?
			.get(0);
		if total.checked_add(delta).is_none_or(|n| n > self.limit) {
			return Err(StateError::Peer("SNAPSHOT_CAPACITY_EXCEEDED"));
		}
		tx.execute(
			"UPDATE hydra.snapshot_manifest SET retained_bytes=retained_bytes+$2 WHERE id=$1",
			&[&self.id, &delta],
		)
		.await?;
		Ok(())
	}
	pub async fn put(&self, records: Vec<Record>) -> Result<()> {
		if records.is_empty() {
			return Ok(());
		}
		if records.len() > codec::MAX_RECORDS {
			return Err(StateError::Peer("SNAPSHOT_RECORD_COUNT"));
		}
		let mut db = self.pool.get().await?;
		let tx = db.transaction().await?;
		self.lock(&tx).await?;
		let mut lookup = std::collections::BTreeSet::new();
		let mut lookup_kinds = Vec::new();
		let mut lookup_origins = Vec::new();
		let mut lookup_ids = Vec::new();
		let mut lookup_fragments = Vec::new();
		let mut lookup_payloads = Vec::new();
		let mut page_bytes = 0usize;
		for r in &records {
			let h = &r.header;
			page_bytes = page_bytes.checked_add(h.encoded_len() + r.payload.len()).ok_or(StateError::Configuration)?;
			if page_bytes > wire::MAX_MESSAGE {
				return Err(StateError::Peer("SNAPSHOT_PAGE_SIZE"));
			}
			let origin = wire::uuid(&h.producer_site_id).map_err(|_| StateError::Peer("SNAPSHOT_ORIGIN"))?;
			let fragment = i32::try_from(h.fragment).map_err(|_| StateError::Configuration)?;
			if !lookup.insert((h.record_type, origin, h.identity.clone(), fragment)) {
				return Err(StateError::Peer("SNAPSHOT_DUPLICATE_RECORD"));
			}
			lookup_kinds.push(h.record_type);
			lookup_origins.push(origin);
			lookup_ids.push(h.identity.clone());
			lookup_fragments.push(fragment);
			lookup_payloads.push(r.payload.clone());
		}
		let rows=tx.query("SELECT s.record_type,s.producer_site,s.identity,s.fragment,CASE WHEN s.record_type=1 THEN s.header END,octet_length(s.header)+octet_length(s.payload),s.payload=t.payload FROM unnest($2::int[],$3::uuid[],$4::bytea[],$5::int[],$6::bytea[]) t(kind,origin,identity,fragment,payload) JOIN hydra.snapshot_staging_record s ON s.snapshot_id=$1 AND s.record_type=t.kind AND s.producer_site=t.origin AND s.identity=t.identity AND s.fragment=t.fragment", &[&self.id,&lookup_kinds,&lookup_origins,&lookup_ids,&lookup_fragments,&lookup_payloads]).await?;
		let mut previous = std::collections::BTreeMap::new();
		for row in rows {
			previous.insert(
				(row.get::<_, i32>(0), row.get::<_, Uuid>(1), row.get::<_, Vec<u8>>(2), row.get::<_, i32>(3)),
				(row.get::<_, Option<Vec<u8>>>(4), row.get::<_, i32>(5), row.get::<_, bool>(6)),
			);
		}
		drop(lookup_payloads);
		let mut kinds = Vec::new();
		let mut origins = Vec::new();
		let mut ids = Vec::new();
		let mut fragments = Vec::new();
		let mut headers = Vec::new();
		let mut payloads = Vec::new();
		let mut delta = 0i64;
		for mut record in records {
			let h = &mut record.header;
			let origin = wire::uuid(&h.producer_site_id).map_err(|_| StateError::Peer("SNAPSHOT_ORIGIN"))?;
			if h.identity.is_empty()
				|| h.identity.len() > 2048
				|| record.payload.is_empty()
				|| record.payload.len() > wire::MAX_EVENT
				|| h.payload_sha256 != Sha256::digest(&record.payload).to_vec()
			{
				return Err(StateError::Peer("SNAPSHOT_RECORD_SIZE"));
			}
			if let Some((bytes, size, same)) = previous.remove(&(h.record_type, origin, h.identity.clone(), h.fragment as i32)) {
				delta -= i64::from(size);
				if h.record_type == 1 {
					let bytes = bytes.ok_or(StateError::Configuration)?;
					let previous = SnapshotRecordHeader::decode(bytes.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_HEADER_FORMAT"))?;
					if !same
						|| previous.journal_epoch != h.journal_epoch
						|| previous.wire_schema != h.wire_schema
						|| previous.min_reader != h.min_reader
						|| previous.sequence_known && h.sequence_known && previous.sequence != h.sequence
					{
						return Err(StateError::Peer("SNAPSHOT_FACT_EQUIVOCATION"));
					}
					if previous.sequence_known && !h.sequence_known {
						h.sequence = previous.sequence;
						h.sequence_known = true;
					}
					h.source_applied |= previous.source_applied;
				}
			}
			let header = h.encode_to_vec();
			if header.len() > codec::MAX_HEADER {
				return Err(StateError::Peer("SNAPSHOT_HEADER_SIZE"));
			}
			delta += i64::try_from(header.len() + record.payload.len()).map_err(|_| StateError::Configuration)?;
			kinds.push(h.record_type);
			origins.push(origin);
			ids.push(h.identity.clone());
			fragments.push(i32::try_from(h.fragment).map_err(|_| StateError::Configuration)?);
			headers.push(header);
			payloads.push(record.payload);
		}
		self.charge(&tx, delta).await?;
		tx.execute("INSERT INTO hydra.snapshot_staging_record(snapshot_id,record_type,producer_site,identity,fragment,header,payload) SELECT $1,t.* FROM unnest($2::integer[],$3::uuid[],$4::bytea[],$5::integer[],$6::bytea[],$7::bytea[]) t ON CONFLICT(snapshot_id,record_type,producer_site,identity,fragment) DO UPDATE SET header=EXCLUDED.header,payload=EXCLUDED.payload", &[&self.id,&kinds,&origins,&ids,&fragments,&headers,&payloads]).await.map_err(identity_error)?;
		tx.commit().await?;
		Ok(())
	}
	pub async fn chunk(&self, chunk: &SnapshotChunk) -> Result<()> {
		let mut db = self.pool.get().await?;
		let tx = db.transaction().await?;
		self.chunk_in(&tx, chunk).await?;
		tx.commit().await?;
		Ok(())
	}
	pub async fn chunk_in(&self, tx: &Transaction<'_>, chunk: &SnapshotChunk) -> Result<()> {
		let bytes = chunk.encode_to_vec();
		if bytes.len() > 512 * 1024 {
			return Err(StateError::Peer("SNAPSHOT_CHUNK_SIZE"));
		}
		self.lock(tx).await?;
		let index_charge: usize = chunk.header_payloads.iter().map(|h| h.len() + 100).sum();
		self.charge(tx, i64::try_from(bytes.len() + index_charge).map_err(|_| StateError::Configuration)?)
			.await?;
		tx.execute(
			"INSERT INTO hydra.snapshot_chunk(snapshot_id,number,canonical_bytes,chunk_hash,chain_hash) VALUES($1,$2,$3,$4,$5)",
			&[&self.id, &(chunk.chunk_number as i32), &bytes, &chunk.sha256, &chunk.chain_sha256],
		)
		.await?;
		let mut kinds = Vec::new();
		let mut origins = Vec::new();
		let mut ids = Vec::new();
		let mut fragments = Vec::new();
		let mut positions = Vec::new();
		let mut hashes = Vec::new();
		let mut epochs = Vec::new();
		let mut sequences = Vec::new();
		for (index, raw) in chunk.header_payloads.iter().enumerate() {
			let h = SnapshotRecordHeader::decode(raw.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_HEADER_FORMAT"))?;
			let origin = wire::uuid(&h.producer_site_id).map_err(|_| StateError::Configuration)?;
			let epoch = wire::uuid(&h.journal_epoch).map_err(|_| StateError::Configuration)?;
			let sequence = h
				.sequence_known
				.then(|| i64::try_from(h.sequence))
				.transpose()
				.map_err(|_| StateError::Configuration)?;
			kinds.push(h.record_type);
			origins.push(origin);
			ids.push(h.identity);
			fragments.push(h.fragment as i32);
			positions.push(index as i32);
			hashes.push(h.payload_sha256);
			epochs.push(epoch);
			sequences.push(sequence);
		}
		tx.execute("INSERT INTO hydra.snapshot_record_index(snapshot_id,record_type,producer_site,identity,fragment,chunk_number,record_number,payload_hash,journal_epoch,sequence) SELECT $1,t.kind,t.origin,t.identity,t.fragment,$2,t.position,t.hash,t.epoch,t.sequence FROM unnest($3::int[],$4::uuid[],$5::bytea[],$6::int[],$7::int[],$8::bytea[],$9::uuid[],$10::bigint[]) t(kind,origin,identity,fragment,position,hash,epoch,sequence)", &[&self.id,&(chunk.chunk_number as i32),&kinds,&origins,&ids,&fragments,&positions,&hashes,&epochs,&sequences]).await.map_err(identity_error)?;
		Ok(())
	}
	pub async fn cleanup_staging(&self) -> Result<()> {
		loop {
			let mut db = self.pool.get().await?;
			let tx = db.transaction().await?;
			tx.query_one("SELECT pg_advisory_xact_lock(3829910791)", &[]).await?;
			let row=tx.query_one("WITH removed AS (DELETE FROM hydra.snapshot_staging_record WHERE ctid IN (SELECT ctid FROM hydra.snapshot_staging_record WHERE snapshot_id=$1 LIMIT 1000) RETURNING octet_length(header)+octet_length(payload) AS size) SELECT count(*)::bigint,COALESCE(sum(size),0)::bigint FROM removed", &[&self.id]).await?;
			let count: i64 = row.get(0);
			let bytes: i64 = row.get(1);
			tx.execute(
				"UPDATE hydra.snapshot_manifest SET retained_bytes=retained_bytes-$2 WHERE id=$1",
				&[&self.id, &bytes],
			)
			.await?;
			tx.commit().await?;
			if count == 0 {
				break;
			}
		}
		Ok(())
	}
	pub async fn replace_identity(&self, kind: i32, origin: Uuid, identity: &[u8]) -> Result<()> {
		if kind == 1 {
			return Err(StateError::Configuration);
		}
		let mut db = self.pool.get().await?;
		let tx = db.transaction().await?;
		self.lock(&tx).await?;
		let bytes:i64=tx.query_one("WITH removed AS (DELETE FROM hydra.snapshot_staging_record WHERE snapshot_id=$1 AND record_type=$2 AND producer_site=$3 AND identity=$4 RETURNING octet_length(header)+octet_length(payload) AS bytes) SELECT COALESCE(sum(bytes),0)::bigint FROM removed", &[&self.id,&kind,&origin,&identity]).await?.get(0);
		self.charge(&tx, -bytes).await?;
		tx.commit().await?;
		Ok(())
	}
	pub async fn whole_hash(&self, kind: i32, origin: Uuid, identity: &[u8], hash: &[u8]) -> Result<()> {
		let mut db = self.pool.get().await?;
		let tx = db.transaction().await?;
		self.lock(&tx).await?;
		let rows = tx
			.query(
				"SELECT fragment,header FROM hydra.snapshot_staging_record WHERE snapshot_id=$1 AND record_type=$2 AND producer_site=$3 AND identity=$4 ORDER BY fragment",
				&[&self.id, &kind, &origin, &identity],
			)
			.await?;
		if rows.len() > 4096 {
			return Err(StateError::Peer("SNAPSHOT_FRAGMENT_LIMIT"));
		}
		let mut fragments = Vec::new();
		let mut headers = Vec::new();
		for row in rows {
			let old: Vec<u8> = row.get(1);
			let mut header = SnapshotRecordHeader::decode(old.as_slice()).map_err(|_| StateError::Configuration)?;
			header.whole_payload_sha256 = hash.to_vec();
			let bytes = header.encode_to_vec();
			if bytes.len() != old.len() {
				return Err(StateError::Conflict);
			}
			fragments.push(row.get::<_, i32>(0));
			headers.push(bytes);
		}
		tx.execute("UPDATE hydra.snapshot_staging_record s SET header=t.header FROM unnest($5::integer[],$6::bytea[]) t(fragment,header) WHERE s.snapshot_id=$1 AND s.record_type=$2 AND s.producer_site=$3 AND s.identity=$4 AND s.fragment=t.fragment", &[&self.id,&kind,&origin,&identity,&fragments,&headers]).await?;
		tx.commit().await?;
		Ok(())
	}
	pub async fn fail(&self, reason: &'static str) -> Result<()> {
		let db = self.pool.get().await?;
		if db
			.execute(
				"UPDATE hydra.snapshot_manifest SET lifecycle='failed',safe_error=$3 WHERE id=$1 AND owner_instance=$2 AND lease_token=1 AND lifecycle='building'",
				&[&self.id, &self.worker, &reason],
			)
			.await? == 1
		{
			db.execute("DELETE FROM hydra.snapshot_pin WHERE kind='export_base' AND pin_id=$1", &[&self.id])
				.await?;
			drop(db);
			self.cleanup_staging().await?;
			let mut db = self.pool.get().await?;
			loop {
				let count:i64=db.query_one("WITH removed AS (DELETE FROM hydra.snapshot_chunk WHERE snapshot_id=$1 AND number IN (SELECT number FROM hydra.snapshot_chunk WHERE snapshot_id=$1 ORDER BY number LIMIT 16) RETURNING 1) SELECT count(*)::bigint FROM removed", &[&self.id]).await?.get(0);
				if count == 0 {
					break;
				}
			}
			let tx = db.transaction().await?;
			tx.query_one("SELECT pg_advisory_xact_lock(3829910791)", &[]).await?;
			tx.execute(
				"UPDATE hydra.snapshot_manifest SET retained_bytes=0 WHERE id=$1 AND owner_instance=$2 AND lifecycle='failed'",
				&[&self.id, &self.worker],
			)
			.await?;
			tx.commit().await?;
		}
		Ok(())
	}
}
