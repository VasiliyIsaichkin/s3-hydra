use super::{ExportRequest, codec, store::Writer};
use crate::{
	replication::{self as p, SnapshotChunk, SnapshotManifest, SnapshotRecordHeader, event_payload::Record},
	state::{Result, StateError},
};
use prost::Message;
use sha2::Digest;
use std::collections::BTreeSet;
use uuid::Uuid;

pub(super) async fn chunks(
	reader: &tokio_postgres::Transaction<'_>,
	writer: &Writer<'_>,
	request: &ExportRequest,
	mut manifest: SnapshotManifest,
	bases: &[Uuid],
) -> Result<SnapshotManifest> {
	let mut previous = vec![0; 32];
	let mut index = codec::index_hasher();
	let mut number = 0u32;
	let mut records = 0u64;
	let mut bytes = 0u64;
	let mut keys = BTreeSet::new();
	let mut after: Option<(i32, Uuid, Vec<u8>, i32)> = None;
	let mut chunk = SnapshotChunk {
		snapshot_id: writer.id.as_bytes().to_vec(),
		format_version: 2,
		..Default::default()
	};
	loop {
		let db = writer.pool.get().await?;
		let (kind, origin, identity, fragment) = after
			.as_ref()
			.map_or((None, None, None, None), |(k, o, i, f)| (Some(*k), Some(*o), Some(i.clone()), Some(*f)));
		let rows=db.query("WITH page AS (SELECT record_type,producer_site,identity,fragment,header,payload FROM hydra.snapshot_staging_record WHERE snapshot_id=$1 AND ($2::integer IS NULL OR (record_type,producer_site,identity,fragment)>($2,$3,$4,$5)) ORDER BY record_type,producer_site,identity,fragment LIMIT 100), bounded AS (SELECT *,sum(octet_length(header)+octet_length(payload)) OVER(ORDER BY record_type,producer_site,identity,fragment) AS total FROM page) SELECT record_type,producer_site,identity,fragment,header,payload FROM bounded WHERE total<=524288 ORDER BY record_type,producer_site,identity,fragment", &[&writer.id,&kind,&origin,&identity,&fragment]).await?;
		drop(db);
		if rows.is_empty() {
			break;
		}
		for row in rows {
			after = Some((row.get(0), row.get(1), row.get(2), row.get(3)));
			let mut header: Vec<u8> = row.get(4);
			let payload: Vec<u8> = row.get(5);
			let mut decoded = SnapshotRecordHeader::decode(header.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_HEADER_FORMAT"))?;
			decoded.cipher_required = false;
			if decoded.record_type == 1 {
				let event = p::EventPayload::decode(payload.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_STORED_EVENT_INVALID"))?;
				if let Some(Record::ConfigMutation(v)) = event.record.as_ref()
					&& let Some(p::config_mutation::Value::SensitiveValue(cipher)) = v.value.as_ref()
				{
					let entity = p::wire::uuid(&v.entity_id).map_err(|e| StateError::Peer(e.0))?;
					let value = serde_json::json!({"cipher":base64::Engine::encode(&base64::engine::general_purpose::STANDARD,cipher.encode_to_vec())});
					decoded.cipher_required = reader
						.query_one(
							"SELECT EXISTS(SELECT 1 FROM config_register WHERE entity_type=$1 AND entity_id=$2 AND field_path=$3 AND value=$4)",
							&[&v.entity_type, &entity, &v.field_path, &value],
						)
						.await?
						.get(0);
					if decoded.cipher_required {
						keys.insert(cipher.key_id.clone());
					}
				}
			}
			header = decoded.encode_to_vec();
			if !chunk.record_payloads.is_empty()
				&& (codec::record_would_exceed(&chunk, header.len(), payload.len(), request.limits.chunk_bytes)
					|| chunk.record_payloads.len() == codec::MAX_RECORDS)
			{
				flush(writer, &mut chunk, &mut previous, &mut number).await?;
			}
			if decoded.record_type == 1 {
				let event = p::EventPayload::decode(payload.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_STORED_EVENT_INVALID"))?;
				if let Some(clock) = p::receive::event_clock(&event)
					&& manifest
						.hlc_watermark
						.as_ref()
						.is_none_or(|old| (old.utc_ms, old.logical_counter) < (clock.utc_ms, clock.logical_counter))
				{
					manifest.hlc_watermark = Some(clock.clone());
				}
			}
			if keys.len() > 32 {
				return Err(StateError::Peer("SNAPSHOT_KEY_LIMIT"));
			}
			codec::index_record(&mut index, &header, &payload);
			records += 1;
			bytes = bytes.checked_add((header.len() + payload.len()) as u64).ok_or(StateError::Configuration)?;
			chunk.header_payloads.push(header);
			chunk.record_payloads.push(payload);
		}
	}
	if !chunk.record_payloads.is_empty() {
		flush(writer, &mut chunk, &mut previous, &mut number).await?;
	}
	manifest.total_chunks = number;
	manifest.record_count = records;
	manifest.metadata_bytes = bytes;
	manifest.final_chunk_chain_sha256 = previous;
	manifest.record_index_sha256 = index.finalize().to_vec();
	manifest.required_key_ids = keys.into_iter().collect();
	manifest.selective_cipher_keys = true;
	codec::validate_manifest(&manifest)?;
	manifest.manifest_sha256 = codec::manifest_hash(&manifest)?;
	let mut db = writer.pool.get().await?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	writer.lock(&tx).await?;
	if tx
		.query_one("SELECT active_generation FROM hydra.projection_state WHERE singleton", &[])
		.await?
		.get::<_, i64>(0)
		!= manifest.source_generation as i64
	{
		return Err(StateError::Peer("SNAPSHOT_SOURCE_GENERATION_CHANGED"));
	}
	tx.execute(
		"UPDATE hydra.snapshot_manifest SET lifecycle='complete',manifest_bytes=$2,lease_until=NULL WHERE id=$1",
		&[&writer.id, &manifest.encode_to_vec()],
	)
	.await?;
	tx.execute("DELETE FROM hydra.snapshot_pin WHERE kind='semantic_base' AND snapshot_id=ANY($1)", &[&bases])
		.await?;
	tx.execute("DELETE FROM hydra.snapshot_pin WHERE kind='export_base' AND pin_id=$1", &[&writer.id])
		.await?;
	tx.execute(
		"INSERT INTO hydra.snapshot_pin(snapshot_id,kind,pin_id) VALUES($1,'semantic_base',$1)",
		&[&writer.id],
	)
	.await?;
	tx.commit().await?;
	drop(db);
	writer.cleanup_staging().await?;
	Ok(manifest)
}
async fn flush(writer: &Writer<'_>, chunk: &mut SnapshotChunk, previous: &mut Vec<u8>, number: &mut u32) -> Result<()> {
	chunk.chunk_number = *number;
	chunk.previous_chain_sha256 = previous.clone();
	chunk.sha256 = codec::chunk_hash(chunk)?;
	chunk.chain_sha256 = codec::chain_hash(previous, &chunk.sha256)?;
	writer.chunk(chunk).await?;
	*previous = chunk.chain_sha256.clone();
	*number = number.checked_add(1).ok_or(StateError::Configuration)?;
	chunk.header_payloads.clear();
	chunk.record_payloads.clear();
	chunk.sha256.clear();
	chunk.chain_sha256.clear();
	chunk.previous_chain_sha256.clear();
	Ok(())
}
