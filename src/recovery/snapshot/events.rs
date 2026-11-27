use super::{
	ExportRequest, codec,
	store::{Record, Writer},
};
use crate::{
	replication::{self as p, SnapshotChunk, SnapshotManifest, SnapshotRecordHeader, SnapshotSiteFact},
	state::{Result, StateError},
};
use prost::Message;
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(super) async fn bases(tx: &Transaction<'_>, writer: &Writer<'_>, exporter: Uuid) -> Result<Vec<Uuid>> {
	let rows=tx.query("SELECT DISTINCT m.id,m.manifest_bytes FROM hydra.snapshot_pin p JOIN hydra.snapshot_manifest m ON m.id=p.snapshot_id WHERE p.kind='semantic_base' AND m.lifecycle='complete' ORDER BY m.id LIMIT 65",&[]).await?;
	if rows.len() > 64 {
		return Err(StateError::Peer("SNAPSHOT_BASE_LIMIT"));
	}
	let mut ids = Vec::new();
	for row in rows {
		let id: Uuid = row.get(0);
		writer.pin_base(id).await?;
		let bytes: Vec<u8> = row.get(1);
		let manifest = SnapshotManifest::decode(bytes.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_BASE_FORMAT"))?;
		codec::validate_manifest(&manifest)?;
		if codec::manifest_hash(&manifest)? != manifest.manifest_sha256 {
			return Err(StateError::Peer("SNAPSHOT_BASE_INTEGRITY"));
		}
		let mut verification = super::verify::Verify::default();
		for n in 0..manifest.total_chunks {
			let bytes: Vec<u8> = tx
				.query_one(
					"SELECT canonical_bytes FROM hydra.snapshot_chunk WHERE snapshot_id=$1 AND number=$2",
					&[&id, &(n as i32)],
				)
				.await?
				.get(0);
			let chunk = SnapshotChunk::decode(bytes.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_BASE_FORMAT"))?;
			if chunk.snapshot_id != manifest.snapshot_id || chunk.chunk_number != n {
				return Err(StateError::Peer("SNAPSHOT_BASE_INTEGRITY"));
			}
			verification.chunk(&manifest, &chunk, None)?;
			let records = chunk
				.header_payloads
				.into_iter()
				.zip(chunk.record_payloads)
				.map(|(h, payload)| {
					Ok(Record {
						header: SnapshotRecordHeader::decode(h.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_HEADER_FORMAT"))?,
						payload,
					})
				})
				.collect::<Result<Vec<_>>>()?;
			// Observation references are the current exporter's state, not an
			// append-only history of prior observers. All base hashes were verified.
			writer
				.put(
					records
						.into_iter()
						.filter(|r| r.header.record_type < 13 || r.header.record_type >= 15 && r.header.producer_site_id != exporter.as_bytes())
						.collect(),
				)
				.await?;
		}
		verification.finish(&manifest)?;
		ids.push(id);
	}
	Ok(ids)
}

pub(super) async fn topology(tx: &Transaction<'_>, writer: &Writer<'_>, request: &ExportRequest, epoch: Uuid) -> Result<()> {
	let active: i64 = tx
		.query_one("SELECT count(*) FROM (SELECT 1 FROM site WHERE NOT deleted LIMIT 33) active", &[])
		.await?
		.get(0);
	if active > 32 {
		return Err(StateError::Peer("SNAPSHOT_ORIGIN_LIMIT"));
	}
	let mut after: Option<Uuid> = None;
	loop {
		let rows = tx
			.query(
				r#"
		 WITH page AS (
		  SELECT *,octet_length(name)::bigint+COALESCE(octet_length(peer_address),0)+128 AS bytes
		  FROM site WHERE $1::uuid IS NULL OR id>$1 ORDER BY id LIMIT 100
		 ), bounded AS (
		  SELECT *,sum(bytes) OVER(ORDER BY id) AS total,row_number() OVER(ORDER BY id) AS position FROM page
		 )
		 SELECT id,CASE WHEN bytes<=262144 THEN name ELSE '' END,
		 CASE WHEN bytes<=262144 THEN peer_address END,deleted,desired_revision,bytes<=262144
		 FROM bounded WHERE total<=524288 OR position=1 ORDER BY id
		"#,
				&[&after],
			)
			.await?;
		if rows.is_empty() {
			return Ok(());
		}
		let mut records = Vec::new();
		for row in rows {
			if !row.get::<_, bool>(5) {
				return Err(StateError::Peer("SNAPSHOT_SITE_SIZE"));
			}
			let id: Uuid = row.get(0);
			let site = SnapshotSiteFact {
				site_id: id.as_bytes().to_vec(),
				name: row.get(1),
				peer_address: row.get::<_, Option<String>>(2).unwrap_or_default(),
				deleted: row.get(3),
				desired_revision: u64::try_from(row.get::<_, i64>(4)).map_err(|_| StateError::Configuration)?,
			};
			records.push(Record::new(2, id.as_bytes().to_vec(), request.context.site, epoch, site.encode_to_vec()));
			after = Some(id);
		}
		writer.put(records).await?;
	}
}

pub(super) async fn journal(tx: &Transaction<'_>, writer: &Writer<'_>, epoch: Uuid, incoming: bool) -> Result<()> {
	let select = if incoming {
		"SELECT sender_site AS producer,event_id,payload_bytes AS payload,sequence,wire_schema,min_reader,state='applied' AS applied,epoch,payload_hash::bytea AS hash,state AS application_state,COALESCE(pending_reason,'') AS pending_reason FROM inbox_event WHERE ($1::uuid IS NULL OR event_id>$1) ORDER BY event_id LIMIT 100"
	} else {
		"SELECT o.producer_site AS producer,o.event_id,o.payload,o.publication_seq AS sequence,o.wire_schema,o.min_reader,true AS applied,COALESCE(p.epoch,$2::uuid) AS epoch,o.payload_hash::bytea AS hash,'applied'::text AS application_state,''::text AS pending_reason FROM outbox_event o LEFT JOIN published_event p ON p.event_id=o.event_id WHERE o.payload_format='protobuf_event_v1' AND ($1::uuid IS NULL OR o.event_id>$1) ORDER BY o.event_id LIMIT 100"
	};
	let sql = format!(
		"WITH page AS ({select}), bounded AS (SELECT *,sum(octet_length(payload)) OVER(ORDER BY event_id) AS total,row_number() OVER(ORDER BY event_id) AS position FROM page) SELECT producer,event_id,payload,sequence,wire_schema,min_reader,applied,epoch,hash,application_state,pending_reason FROM bounded WHERE total<=524288 OR position=1 ORDER BY event_id"
	);
	let mut after: Option<Uuid> = None;
	loop {
		let rows = if incoming {
			tx.query(&sql, &[&after]).await?
		} else {
			tx.query(&sql, &[&after, &epoch]).await?
		};
		if rows.is_empty() {
			break;
		}
		let mut records = Vec::new();
		for row in rows {
			let producer: Uuid = row.get(0);
			let id: Uuid = row.get(1);
			let bytes: Vec<u8> = row.get(2);
			if Sha256::digest(&bytes).to_vec() != row.get::<_, Vec<u8>>(8) {
				return Err(StateError::Peer("SNAPSHOT_STORED_EVENT_HASH"));
			}
			let sequence: Option<i64> = row.get(3);
			let origin_epoch: Uuid = row.get(7);
			let mut record = Record::new(1, id.as_bytes().to_vec(), producer, origin_epoch, bytes);
			record.header.sequence_known = sequence.is_some();
			record.header.sequence = sequence.unwrap_or(0) as u64;
			record.header.wire_schema = row.get::<_, i32>(4) as u32;
			record.header.min_reader = row.get::<_, i32>(5) as u32;
			record.header.source_applied = row.get(6);
			record.header.application_state = row.get(9);
			record.header.pending_reason = row.get(10);
			p::wire::validate_payload(&record.payload, record.header.wire_schema, record.header.min_reader)
				.map_err(|_| StateError::Peer("SNAPSHOT_STORED_EVENT_INVALID"))?;
			records.push(record);
			after = Some(id);
		}
		writer.put(records).await?;
	}
	Ok(())
}
