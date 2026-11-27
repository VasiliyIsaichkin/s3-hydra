use super::transfer::fixture;
use s3_hydra::{
	recovery::snapshot::{codec, import::Import},
	replication as p,
};
use uuid::Uuid;

#[tokio::test]
async fn p13_import_rejects_hash_valid_ambiguous_or_unbounded_manifest_frontiers_before_staging() {
	let (db, manifest, mut request) = fixture().await;
	let mut bad = Vec::new();
	let mut m = manifest.clone();
	m.origin_coverage.push(m.origin_coverage[0].clone());
	bad.push(("duplicate coverage", m));
	let mut m = manifest.clone();
	m.origin_coverage.clear();
	bad.push(("missing exporter coverage", m));
	let mut m = manifest.clone();
	m.origin_coverage[0].journal_epoch = Uuid::new_v4().as_bytes().to_vec();
	bad.push(("wrong exporter epoch", m));
	let mut m = manifest.clone();
	m.origin_coverage.push(p::SnapshotOriginCoverage {
		producer_site_id: db.secondary.as_bytes().to_vec(),
		journal_epoch: Uuid::new_v4().as_bytes().to_vec(),
		received_through: u64::MAX,
		..Default::default()
	});
	bad.push(("overflow frontier", m));
	let mut m = manifest.clone();
	m.origin_coverage.push(p::SnapshotOriginCoverage {
		producer_site_id: db.secondary.as_bytes().to_vec(),
		journal_epoch: Uuid::new_v4().as_bytes().to_vec(),
		received_through: 1,
		applied_through: 2,
		..Default::default()
	});
	bad.push(("applied beyond received", m));
	let mut m = manifest.clone();
	m.required_key_ids = vec![Uuid::nil().to_string()];
	bad.push(("nil key", m));
	let mut m = manifest.clone();
	m.required_key_ids = vec!["not-a-key-id".into()];
	bad.push(("invalid key", m));
	let mut m = manifest.clone();
	m.total_chunks = u32::MAX;
	bad.push(("chunk index overflow", m));
	let mut m = manifest.clone();
	m.record_count = 1;
	m.total_chunks = 2;
	bad.push(("impossible nonempty chunks", m));
	let mut accepted = Vec::new();
	for (label, mut m) in bad {
		m.manifest_sha256 = codec::manifest_hash(&m).unwrap();
		request.operation = Uuid::new_v4();
		if let Ok(import) = Import::begin(&db.pool, &request, &m).await {
			accepted.push(label);
			db.pool
				.get()
				.await
				.unwrap()
				.execute("UPDATE hydra.snapshot_manifest SET lifecycle='failed' WHERE id=$1", &[&import.id])
				.await
				.unwrap();
		}
	}
	assert!(accepted.is_empty(), "invalid manifests admitted into staging: {accepted:?}");
}
#[test]
fn p13_seal_budget_includes_hash_fields_and_the_next_chunk_number() {
	use prost::Message;
	use s3_hydra::{
		recovery::snapshot::codec,
		replication::{SnapshotChunk, codec::Bounds},
	};
	let limit = 512 * 1024;
	let chunk = SnapshotChunk {
		snapshot_id: vec![1; 16],
		format_version: 2,
		chunk_number: 127,
		header_payloads: vec![vec![2; 64]],
		record_payloads: vec![vec![3; 262000]],
		..Default::default()
	};
	let header = vec![4; 64];
	let payload = vec![5; limit - chunk.encoded_len() - header.len() - 64];
	let mut sealed = chunk.clone();
	sealed.header_payloads.push(header.clone());
	sealed.record_payloads.push(payload.clone());
	sealed.chunk_number = 128;
	sealed.sha256 = vec![0; 32];
	sealed.chain_sha256 = vec![0; 32];
	sealed.previous_chain_sha256 = vec![0; 32];
	assert!(sealed.encode_to_vec().len() > limit);
	assert!(SnapshotChunk::preflight(&sealed.encode_to_vec()).is_err());
	assert!(
		codec::record_would_exceed(&chunk, header.len(), payload.len(), limit),
		"flush before sealing would exceed the wire limit"
	);
	assert!(!codec::record_would_exceed(&chunk, header.len(), payload.len() - 256, limit));
}
