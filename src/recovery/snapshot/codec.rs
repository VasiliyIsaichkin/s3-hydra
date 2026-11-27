use crate::{
	replication::{SnapshotChunk, SnapshotManifest, SnapshotRecordHeader, wire},
	state::{Result, StateError},
};
use prost::Message;
use sha2::{Digest, Sha256};
pub const MAX_RECORDS: usize = 1000;
pub const MAX_HEADER: usize = 8192;

pub fn record_would_exceed(chunk: &SnapshotChunk, header_bytes: usize, payload_bytes: usize, limit: usize) -> bool {
	// Flush adds three SHA-256 fields and can grow the u32 chunk number.
	const SEAL_BYTES: usize = 3 * (1 + 1 + 32) + 1 + 5;
	chunk
		.encoded_len()
		.saturating_add(header_bytes)
		.saturating_add(payload_bytes)
		.saturating_add(16 + SEAL_BYTES)
		> limit
}
pub fn chunk_hash(value: &SnapshotChunk) -> Result<Vec<u8>> {
	if value.format_version != 2
		|| value.header_payloads.len() != value.record_payloads.len()
		|| value.record_payloads.is_empty()
		|| value.record_payloads.len() > MAX_RECORDS
		|| value.snapshot_id.len() != 16
	{
		return Err(StateError::Peer("SNAPSHOT_CHUNK_BOUNDS"));
	}
	let mut hash = Sha256::new();
	hash.update(b"s3-hydra-snapshot-chunk-v2\0");
	hash.update(&value.snapshot_id);
	hash.update(value.chunk_number.to_be_bytes());
	hash.update((value.record_payloads.len() as u32).to_be_bytes());
	for (header, payload) in value.header_payloads.iter().zip(&value.record_payloads) {
		if header.len() > MAX_HEADER || payload.is_empty() || payload.len() > wire::MAX_EVENT {
			return Err(StateError::Peer("SNAPSHOT_RECORD_SIZE"));
		}
		hash.update((header.len() as u32).to_be_bytes());
		hash.update(header);
		hash.update((payload.len() as u32).to_be_bytes());
		hash.update(payload);
	}
	Ok(hash.finalize().to_vec())
}
pub fn chain_hash(previous: &[u8], hash: &[u8]) -> Result<Vec<u8>> {
	if previous.len() != 32 || hash.len() != 32 {
		return Err(StateError::Peer("SNAPSHOT_CHAIN_SIZE"));
	}
	let mut next = Sha256::new();
	next.update(b"s3-hydra-snapshot-chain-v2\0");
	next.update(previous);
	next.update(hash);
	Ok(next.finalize().to_vec())
}
pub fn manifest_hash(value: &SnapshotManifest) -> Result<Vec<u8>> {
	for id in [&value.snapshot_id, &value.installation_id, &value.source_site_id, &value.journal_epoch] {
		wire::uuid(id).map_err(|_| StateError::Peer("SNAPSHOT_MANIFEST_ID"))?;
	}
	if value.format_version != 2
		|| value.schema_version != 3
		|| value.min_reader_version != 3
		|| value.final_chunk_chain_sha256.len() != 32
		|| value.record_index_sha256.len() != 32
		|| value.required_key_ids.len() > 32
		|| value.origin_coverage.len() > 32
		|| value.source_generation == 0
		|| [value.source_generation, value.barrier_sequence, value.record_count, value.metadata_bytes]
			.iter()
			.any(|n| *n > i64::MAX as u64)
	{
		return Err(StateError::Peer("SNAPSHOT_MANIFEST_BOUNDS"));
	}
	let mut canonical = value.clone();
	canonical.manifest_sha256.clear();
	let mut hash = Sha256::new();
	hash.update(b"s3-hydra-snapshot-manifest-v2\0");
	hash.update(canonical.encode_to_vec());
	Ok(hash.finalize().to_vec())
}
pub fn verify_chunk(value: &SnapshotChunk, expected: &[u8]) -> Result<()> {
	if value.encoded_len() > 512 * 1024
		|| value.previous_chain_sha256 != expected
		|| chunk_hash(value)? != value.sha256
		|| chain_hash(expected, &value.sha256)? != value.chain_sha256
	{
		return Err(StateError::Peer("SNAPSHOT_CHUNK_INTEGRITY"));
	}
	for (header, payload) in value.header_payloads.iter().zip(&value.record_payloads) {
		let header = SnapshotRecordHeader::decode(header.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_HEADER_FORMAT"))?;
		if header.identity.is_empty()
			|| header.identity.len() > 2048
			|| header.fragments == 0
			|| header.fragment >= header.fragments
			|| header.payload_sha256 != Sha256::digest(payload).to_vec()
			|| header.whole_payload_sha256.len() != 32
		{
			return Err(StateError::Peer("SNAPSHOT_RECORD_INTEGRITY"));
		}
	}
	Ok(())
}

/// Hashing preserves canonical vectors. Admission additionally validates the
/// meaning of counters/coverage before any staging row or bigint conversion.
pub fn validate_manifest(value: &SnapshotManifest) -> Result<()> {
	manifest_hash(value)?;
	let chunks = u64::from(value.total_chunks);
	if value.total_chunks > i32::MAX as u32
		|| chunks > value.record_count
		|| value.record_count > chunks * MAX_RECORDS as u64
		|| value.metadata_bytes > chunks * wire::MAX_MESSAGE as u64
		|| (chunks == 0) != (value.metadata_bytes == 0)
		|| value.metadata_bytes < value.record_count
	{
		return Err(StateError::Peer("SNAPSHOT_MANIFEST_COUNTS"));
	}
	let mut keys = std::collections::BTreeSet::new();
	for key in &value.required_key_ids {
		let id = uuid::Uuid::parse_str(key).map_err(|_| StateError::Peer("SNAPSHOT_MANIFEST_KEY"))?;
		if id.is_nil() || id.to_string() != *key || !keys.insert(id) {
			return Err(StateError::Peer("SNAPSHOT_MANIFEST_KEY"));
		}
	}
	let mut coverage = std::collections::BTreeSet::new();
	let mut exporter = false;
	for c in &value.origin_coverage {
		let site = wire::uuid(&c.producer_site_id).map_err(|_| StateError::Peer("SNAPSHOT_COVERAGE_ID"))?;
		let epoch = wire::uuid(&c.journal_epoch).map_err(|_| StateError::Peer("SNAPSHOT_COVERAGE_EPOCH"))?;
		if !coverage.insert((site, epoch))
			|| [
				c.published_through,
				c.received_through,
				c.applied_through,
				c.snapshot_covered_through,
				c.snapshot_applied_through,
				c.segment_received_through,
				c.segment_applied_through,
			]
			.iter()
			.any(|v| *v > i64::MAX as u64)
			|| c.snapshot_applied_through > c.snapshot_covered_through
			|| c.segment_applied_through > c.segment_received_through
		{
			return Err(StateError::Peer("SNAPSHOT_COVERAGE_BOUNDS"));
		}
		if c.producer_site_id == value.source_site_id && c.journal_epoch == value.journal_epoch {
			if c.published_through != value.barrier_sequence || c.applied_through != value.barrier_sequence {
				return Err(StateError::Peer("SNAPSHOT_EXPORTER_COVERAGE"));
			}
			exporter = true;
		} else if c.applied_through > c.received_through {
			return Err(StateError::Peer("SNAPSHOT_COVERAGE_PREFIX"));
		}
	}
	if !exporter {
		return Err(StateError::Peer("SNAPSHOT_EXPORTER_COVERAGE"));
	}
	if let Some(clock) = &value.hlc_watermark {
		crate::replication::config::clock_tuple(clock).map_err(|_| StateError::Peer("SNAPSHOT_CLOCK"))?;
	}
	Ok(())
}
pub fn index_hasher() -> Sha256 {
	let mut h = Sha256::new();
	h.update(b"s3-hydra-snapshot-index-v2\0");
	h
}
pub fn index_record(hash: &mut Sha256, header: &[u8], payload: &[u8]) {
	hash.update((header.len() as u32).to_be_bytes());
	hash.update(header);
	hash.update(Sha256::digest(payload));
}
