//! Bounded durable metadata transport, not a production-size object catalogue.
use super::{pair::Peer, support::Database};
use prost::Message;
use s3_hydra::{
	recovery::snapshot::{
		codec,
		import::{Import, ImportRequest},
	},
	replication as p,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

fn chunk(site: Uuid, epoch: Uuid, id: Uuid, number: u32, previous: Vec<u8>) -> p::SnapshotChunk {
	let mut chunk = p::SnapshotChunk {
		snapshot_id: id.as_bytes().to_vec(),
		format_version: 2,
		chunk_number: number,
		previous_chain_sha256: previous,
		..Default::default()
	};
	for offset in 0..1000u64 {
		let index = number as u64 * 1000 + offset;
		let identity = Uuid::from_u128(index as u128 + 1);
		let payload = p::EventPayload {
			record: Some(p::event_payload::Record::CapabilityRequirement(p::CapabilityRequirement {
				bucket_id: Uuid::from_u128(1).as_bytes().to_vec(),
				capability: format!("stream-{index:06}"),
				operation: "GetObject".into(),
				required_evidence: vec!["functional_positive".into()],
				reason: "first_use".into(),
				first_seen_clock: Some(p::Clock {
					utc_ms: index as i64 + 1,
					site_id: site.as_bytes().to_vec(),
					action_id: identity.as_bytes().to_vec(),
					..Default::default()
				}),
				..Default::default()
			})),
		}
		.encode_to_vec();
		let hash = Sha256::digest(&payload).to_vec();
		let header = p::SnapshotRecordHeader {
			record_type: 1,
			identity: identity.as_bytes().to_vec(),
			producer_site_id: site.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			wire_schema: 3,
			min_reader: 3,
			payload_sha256: hash.clone(),
			fragments: 1,
			whole_payload_sha256: hash,
			whole_payload_bytes: payload.len() as u64,
			..Default::default()
		}
		.encode_to_vec();
		chunk.header_payloads.push(header);
		chunk.record_payloads.push(payload);
	}
	chunk.sha256 = codec::chunk_hash(&chunk).unwrap();
	chunk.chain_sha256 = codec::chain_hash(&chunk.previous_chain_sha256, &chunk.sha256).unwrap();
	chunk
}

#[tokio::test]
#[ignore = "owned P13 acceptance metadata stream, run explicitly"]
async fn p13_metadata_100000_records_stage_verify_with_one_bounded_chunk_and_independent_oracle() {
	let expected = std::env::var("HYDRA_P13_METADATA_ORACLE_SHA256").expect("independent Bun oracle required");
	assert!(expected.len() == 64 && expected.bytes().all(|b| b.is_ascii_hexdigit()));
	let db = Database::fresh(true).await;
	let peer = Peer::fresh(&db).await;
	let epoch = Uuid::new_v4();
	let id = Uuid::new_v4();
	let mut previous = vec![0; 32];
	let mut index = codec::index_hasher();
	let mut bytes = 0u64;
	let mut peak = 0;
	for n in 0..100 {
		let c = chunk(db.context.site, epoch, id, n, previous);
		peak = peak.max(c.encoded_len());
		assert!(c.encoded_len() <= 512 * 1024);
		for (h, p) in c.header_payloads.iter().zip(&c.record_payloads) {
			codec::index_record(&mut index, h, p);
			bytes += (h.len() + p.len()) as u64;
		}
		previous = c.chain_sha256;
	}
	let mut manifest = p::SnapshotManifest {
		snapshot_id: id.as_bytes().to_vec(),
		source_site_id: db.context.site.as_bytes().to_vec(),
		installation_id: db.context.installation.as_bytes().to_vec(),
		journal_epoch: epoch.as_bytes().to_vec(),
		format_version: 2,
		schema_version: 3,
		min_reader_version: 3,
		source_generation: 1,
		total_chunks: 100,
		record_count: 100_000,
		metadata_bytes: bytes,
		record_index_sha256: index.finalize().to_vec(),
		final_chunk_chain_sha256: previous,
		origin_coverage: vec![p::SnapshotOriginCoverage {
			producer_site_id: db.context.site.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			..Default::default()
		}],
		..Default::default()
	};
	manifest.manifest_sha256 = codec::manifest_hash(&manifest).unwrap();
	let import = Import::begin(
		&peer.pool,
		&ImportRequest {
			context: peer.context,
			donor: db.context.site,
			operation: Uuid::new_v4(),
			worker: Uuid::new_v4(),
			limits: Default::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	let mut previous = vec![0; 32];
	let mut oracle = Sha256::new();
	for n in 0..100 {
		let c = chunk(db.context.site, epoch, id, n, previous);
		for raw in &c.record_payloads {
			let payload = p::EventPayload::decode(raw.as_slice()).unwrap();
			let Some(p::event_payload::Record::CapabilityRequirement(v)) = payload.record else {
				panic!("wrong decoded record")
			};
			oracle.update(format!("{}|{}\n", v.capability, v.first_seen_clock.unwrap().utc_ms).as_bytes());
		}
		assert_eq!(import.accept(&peer.pool, &c).await.unwrap(), n + 1);
		previous = c.chain_sha256;
	}
	import.finish(&peer.pool, &db.keyring).await.unwrap();
	let actual = oracle.finalize().iter().map(|byte| format!("{byte:02x}")).collect::<String>();
	assert_eq!(actual, expected, "independent record-content and ordering oracle");
	let c = peer.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.snapshot_staging_record WHERE snapshot_id=$1", &[&import.id])
			.await
			.unwrap()
			.get::<_, i64>(0),
		100_000
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM object_revision", &[]).await.unwrap().get::<_, i64>(0),
		0,
		"staging is not a fabricated 100k object catalogue"
	);
	println!(
		"P13_SCALE_METADATA {}",
		serde_json::json!({"records":100_000,"chunks":100,"metadataBytes":bytes,"peakEncodedChunkBytes":peak,"oracleSha256":expected,"activeObjects":0})
	);
}
