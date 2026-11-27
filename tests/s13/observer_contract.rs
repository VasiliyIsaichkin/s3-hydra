use super::support::Database;
use prost::Message;
use s3_hydra::{
	recovery::snapshot::{
		Limits, codec,
		import::{Import, ImportRequest},
	},
	replication::{self as p, journal},
	state::StateError,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[tokio::test]
async fn p13_observer_reference_must_be_authored_by_the_snapshot_exporter() {
	invalid_reference(true).await;
}
#[tokio::test]
async fn p13_observer_reference_cannot_hide_metadata_in_extra_fragments() {
	invalid_reference(false).await;
}

async fn invalid_reference(foreign: bool) {
	let db = Database::fresh(true).await;
	let epoch = Uuid::new_v4();
	let id = Uuid::new_v4();
	let identity = Uuid::new_v4();
	let origin = if foreign { db.secondary } else { db.context.site };
	let body = b"{\"kind\":\"observation_checkpoint\",\"row\":{}}".to_vec();
	let payloads = if foreign { vec![body] } else { vec![body, b" ".to_vec()] };
	let whole = Sha256::digest(payloads.concat()).to_vec();
	let length = payloads.iter().map(Vec::len).sum::<usize>() as u64;
	let mut chunk = p::SnapshotChunk {
		snapshot_id: id.as_bytes().to_vec(),
		format_version: 2,
		previous_chain_sha256: vec![0; 32],
		..Default::default()
	};
	let mut index = codec::index_hasher();
	let mut bytes = 0;
	for (n, payload) in payloads.iter().enumerate() {
		let header = p::SnapshotRecordHeader {
			record_type: 13,
			identity: identity.as_bytes().to_vec(),
			producer_site_id: origin.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			fragment: n as u32,
			fragments: payloads.len() as u32,
			whole_payload_bytes: length,
			whole_payload_sha256: whole.clone(),
			payload_sha256: Sha256::digest(payload).to_vec(),
			..Default::default()
		}
		.encode_to_vec();
		codec::index_record(&mut index, &header, payload);
		bytes += header.len() + payload.len();
		chunk.header_payloads.push(header);
		chunk.record_payloads.push(payload.clone());
	}
	chunk.sha256 = codec::chunk_hash(&chunk).unwrap();
	chunk.chain_sha256 = codec::chain_hash(&chunk.previous_chain_sha256, &chunk.sha256).unwrap();
	let mut manifest = p::SnapshotManifest {
		snapshot_id: id.as_bytes().to_vec(),
		source_site_id: db.context.site.as_bytes().to_vec(),
		installation_id: db.context.installation.as_bytes().to_vec(),
		journal_epoch: epoch.as_bytes().to_vec(),
		format_version: 2,
		schema_version: 3,
		min_reader_version: 3,
		source_generation: 1,
		origin_coverage: vec![p::SnapshotOriginCoverage {
			producer_site_id: db.context.site.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			..Default::default()
		}],
		total_chunks: 1,
		record_count: payloads.len() as u64,
		metadata_bytes: bytes as u64,
		final_chunk_chain_sha256: chunk.chain_sha256.clone(),
		record_index_sha256: index.finalize().to_vec(),
		..Default::default()
	};
	manifest.manifest_sha256 = codec::manifest_hash(&manifest).unwrap();
	let import = Import::begin(
		&db.pool,
		&ImportRequest {
			context: journal::Context {
				site: db.secondary,
				..db.context
			},
			donor: db.context.site,
			operation: Uuid::new_v4(),
			worker: Uuid::new_v4(),
			limits: Limits::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	import.accept(&db.pool, &chunk).await.unwrap();
	let result = import.finish(&db.pool, &db.keyring).await;
	let expected = if foreign {
		"SNAPSHOT_OBSERVER_ORIGIN"
	} else {
		"SNAPSHOT_OBSERVER_FRAGMENTED"
	};
	assert!(
		matches!(result,Err(StateError::Peer(code)) if code==expected),
		"valid outer hashes cannot authorize {expected}: {result:?}"
	);
}
