//! Incremental verification: at most one bounded chunk and one digest context.
use super::codec;
use crate::{
	replication::{self as p, SnapshotChunk, SnapshotManifest, SnapshotRecordHeader},
	security::KeyRing,
	state::{Result, StateError},
};
use prost::Message;
use sha2::{Digest, Sha256};
use uuid::Uuid;
type Identity = (i32, Vec<u8>, Vec<u8>);
struct Fragment {
	identity: Identity,
	next: u32,
	count: u32,
	bytes: u64,
	expected_bytes: u64,
	hash: Sha256,
	expected_hash: Vec<u8>,
}
pub(super) struct Verify {
	number: u32,
	chain: Vec<u8>,
	count: u64,
	bytes: u64,
	index: Sha256,
	last: Option<Identity>,
	fragment: Option<Fragment>,
	keys: std::collections::BTreeSet<String>,
}
impl Default for Verify {
	fn default() -> Self {
		Self {
			number: 0,
			chain: vec![0; 32],
			count: 0,
			bytes: 0,
			index: codec::index_hasher(),
			last: None,
			fragment: None,
			keys: Default::default(),
		}
	}
}
impl Verify {
	pub fn chunk(&mut self, manifest: &SnapshotManifest, chunk: &SnapshotChunk, keys: Option<&KeyRing>) -> Result<()> {
		if chunk.snapshot_id != manifest.snapshot_id || chunk.chunk_number != self.number || self.number >= manifest.total_chunks {
			return Err(StateError::Peer("SNAPSHOT_CHUNK_OUT_OF_ORDER"));
		}
		codec::verify_chunk(chunk, &self.chain)?;
		for (header, payload) in chunk.header_payloads.iter().zip(&chunk.record_payloads) {
			let h = SnapshotRecordHeader::decode(header.as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_HEADER_FORMAT"))?;
			p::wire::uuid(&h.producer_site_id).map_err(|_| StateError::Peer("SNAPSHOT_ORIGIN"))?;
			p::wire::uuid(&h.journal_epoch).map_err(|_| StateError::Peer("SNAPSHOT_EPOCH"))?;
			if matches!(h.record_type, 13 | 14) {
				if h.producer_site_id != manifest.source_site_id {
					return Err(StateError::Peer("SNAPSHOT_OBSERVER_ORIGIN"));
				}
				if h.fragments != 1 {
					return Err(StateError::Peer("SNAPSHOT_OBSERVER_FRAGMENTED"));
				}
			}
			if !(1..=16).contains(&h.record_type)
				|| h.whole_payload_bytes == 0
				|| h.whole_payload_bytes > 32 * 1024 * 1024
				|| h.fragments > 4096
				|| h.sequence > i64::MAX as u64
				|| h.sequence_known && h.sequence == 0
				|| !h.sequence_known && h.sequence != 0
			{
				return Err(StateError::Peer("SNAPSHOT_RECORD_BOUNDS"));
			}
			let identity = (h.record_type, h.producer_site_id.clone(), h.identity.clone());
			if h.fragment == 0 {
				if self.fragment.is_some() || self.last.as_ref().is_some_and(|old| old >= &identity) {
					return Err(StateError::Peer("SNAPSHOT_RECORD_ORDER"));
				}
				self.fragment = Some(Fragment {
					identity: identity.clone(),
					next: 0,
					count: h.fragments,
					bytes: 0,
					expected_bytes: h.whole_payload_bytes,
					hash: Sha256::new(),
					expected_hash: h.whole_payload_sha256.clone(),
				});
				self.last = Some(identity.clone());
			}
			let f = self.fragment.as_mut().ok_or(StateError::Peer("SNAPSHOT_FRAGMENT_MISSING"))?;
			if f.identity != identity
				|| f.next != h.fragment
				|| f.count != h.fragments
				|| f.expected_bytes != h.whole_payload_bytes
				|| f.expected_hash != h.whole_payload_sha256
			{
				return Err(StateError::Peer("SNAPSHOT_FRAGMENT_CONTRACT"));
			}
			f.hash.update(payload);
			f.bytes = f.bytes.checked_add(payload.len() as u64).ok_or(StateError::Configuration)?;
			f.next += 1;
			if f.next == f.count {
				let f = self.fragment.take().ok_or(StateError::Configuration)?;
				if f.bytes != f.expected_bytes || f.hash.finalize().to_vec() != f.expected_hash {
					return Err(StateError::Peer("SNAPSHOT_WHOLE_RECORD_HASH"));
				}
			}
			if h.record_type == 1 {
				if h.fragments != 1 {
					return Err(StateError::Peer("SNAPSHOT_EVENT_FRAGMENTED"));
				}
				let event = p::wire::validate_payload(payload, h.wire_schema, h.min_reader).map_err(|_| StateError::Peer("SNAPSHOT_EVENT_FORMAT"))?;
				if h.cipher_required
					&& (!manifest.selective_cipher_keys
						|| !matches!(event.record.as_ref(), Some(p::event_payload::Record::ConfigMutation(v)) if matches!(v.value,Some(p::config_mutation::Value::SensitiveValue(_)))))
				{
					return Err(StateError::Peer("SNAPSHOT_CIPHER_SELECTION"));
				}
				if let Some(p::event_payload::Record::ConfigMutation(value)) = event.record.as_ref()
					&& let Some(p::config_mutation::Value::SensitiveValue(cipher)) = value.value.as_ref()
					&& (!manifest.selective_cipher_keys || h.cipher_required)
				{
					self.keys.insert(cipher.key_id.clone());
					// Authentication is checked without persisting or displaying plaintext.
					if let Some(keys) = keys {
						let _secret = p::config::open(
							keys,
							Uuid::from_slice(&manifest.installation_id).map_err(|_| StateError::Configuration)?,
							cipher,
						)?;
					}
				}
			}
			self.count += 1;
			self.bytes = self.bytes.checked_add((header.len() + payload.len()) as u64).ok_or(StateError::Configuration)?;
			codec::index_record(&mut self.index, header, payload);
		}
		self.chain = chunk.chain_sha256.clone();
		self.number += 1;
		Ok(())
	}
	pub fn finish(self, manifest: &SnapshotManifest) -> Result<()> {
		if self.fragment.is_some()
			|| self.number != manifest.total_chunks
			|| self.chain != manifest.final_chunk_chain_sha256
			|| self.count != manifest.record_count
			|| self.bytes != manifest.metadata_bytes
			|| self.index.finalize().to_vec() != manifest.record_index_sha256
			|| self.keys.into_iter().collect::<Vec<_>>() != manifest.required_key_ids
		{
			return Err(StateError::Peer("SNAPSHOT_MANIFEST_COVERAGE"));
		}
		Ok(())
	}
}
