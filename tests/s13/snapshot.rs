use super::support::Database;
use prost::Message;
use s3_hydra::{
	recovery::snapshot::{self, ExportRequest, Limits},
	replication::{self as p, journal},
};
use tokio_postgres::IsolationLevel;
use uuid::Uuid;

#[test]
fn p13_snapshot_hashes_match_independent_bun_vectors() {
	let v: serde_json::Value = serde_json::from_str(include_str!("../../docs/contracts/P13-snapshot-hash-vectors.json")).unwrap();
	fn hex(s: &str) -> Vec<u8> {
		(0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
	}
	let id = Uuid::parse_str(v["snapshotId"].as_str().unwrap()).unwrap().as_bytes().to_vec();
	let chunk = p::SnapshotChunk {
		snapshot_id: id.clone(),
		chunk_number: 0,
		record_payloads: vec![hex(v["payloadHex"].as_str().unwrap())],
		header_payloads: vec![hex(v["headerHex"].as_str().unwrap())],
		format_version: 2,
		..Default::default()
	};
	let digest = snapshot::codec::chunk_hash(&chunk).unwrap();
	assert_eq!(digest, hex(v["chunkSha256"].as_str().unwrap()));
	let chain = snapshot::codec::chain_hash(&[0; 32], &digest).unwrap();
	assert_eq!(chain, hex(v["chainSha256"].as_str().unwrap()));
	let manifest = p::SnapshotManifest {
		snapshot_id: id.clone(),
		source_site_id: id.clone(),
		installation_id: id.clone(),
		journal_epoch: id,
		barrier_sequence: v["barrier"].as_str().unwrap().parse().unwrap(),
		schema_version: 3,
		total_chunks: 1,
		final_chunk_chain_sha256: chain,
		format_version: 2,
		min_reader_version: 3,
		record_count: 1,
		metadata_bytes: 9,
		record_index_sha256: hex(v["indexSha256"].as_str().unwrap()),
		exported_at_us: 1234,
		source_generation: v["generation"].as_str().unwrap().parse().unwrap(),
		..Default::default()
	};
	assert_eq!(manifest.encode_to_vec(), hex(v["manifestHex"].as_str().unwrap()));
	assert_eq!(snapshot::codec::manifest_hash(&manifest).unwrap(), hex(v["manifestSha256"].as_str().unwrap()));
}

fn request(db: &Database) -> ExportRequest {
	ExportRequest {
		context: db.context,
		operation: Uuid::new_v4(),
		recipient: db.secondary,
		worker: Uuid::new_v4(),
		limits: Limits::default(),
	}
}
async fn append(db: &Database, id: Uuid) -> Vec<u8> {
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let (payload, clock) = db.payload(id);
	let bytes = payload.encode_to_vec();
	journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	tx.commit().await.unwrap();
	bytes
}

async fn event_payloads(db: &Database, manifest: &p::SnapshotManifest) -> Vec<(p::SnapshotRecordHeader, Vec<u8>)> {
	let mut result = Vec::new();
	for number in 0..manifest.total_chunks {
		let chunk = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), number)
			.await
			.unwrap()
			.unwrap();
		for (header, bytes) in chunk.header_payloads.into_iter().zip(chunk.record_payloads) {
			let header = p::SnapshotRecordHeader::decode(header.as_slice()).unwrap();
			if header.record_type == p::SnapshotRecordType::SnapshotEventFact as i32 {
				result.push((header, bytes));
			}
		}
	}
	result
}

#[tokio::test]
async fn p13_new_snapshot_keeps_its_semantic_base_after_transport_deletion() {
	let db = Database::fresh(true).await;
	let id = Uuid::new_v4();
	let bytes = append(&db, id).await;
	journal::publish(&db.pool, 100).await.unwrap();
	let first = snapshot::export(&db.pool, &request(&db)).await.unwrap();
	assert!(!event_payloads(&db, &first).await.is_empty());
	let c = db.pool.get().await.unwrap();
	c.execute("DELETE FROM published_event WHERE event_id=$1", &[&id]).await.unwrap();
	c.execute("DELETE FROM outbox_event WHERE event_id=$1", &[&id]).await.unwrap();
	drop(c);
	let second = snapshot::export(&db.pool, &request(&db)).await.unwrap();
	let records = event_payloads(&db, &second).await;
	assert_eq!(records.len(), 1);
	assert_eq!(records[0].0.identity, id.as_bytes());
	assert_eq!(records[0].1, bytes);
	assert_eq!(records[0].0.sequence, 1);
}

#[tokio::test]
async fn p13_export_preserves_third_party_origin_and_applied_above_a_hole() {
	use p::event_payload::Record;
	let db = Database::fresh(true).await;
	let epoch = Uuid::new_v4();
	let known = Uuid::new_v4();
	let third = Uuid::new_v4();
	let c = db.pool.get().await.unwrap();
	c.execute("INSERT INTO site(id,name) VALUES($1,'site-third-fixture')", &[&third]).await.unwrap();
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&third])
		.await
		.unwrap();
	drop(c);
	db.pool
		.get()
		.await
		.unwrap()
		.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p13-known')", &[&known])
		.await
		.unwrap();
	let mut events = Vec::new();
	for (i, bucket) in [Uuid::new_v4(), known].into_iter().enumerate() {
		let action = Uuid::new_v4();
		let clock = p::Clock {
			utc_ms: 100 + i as i64,
			logical_counter: 0,
			site_id: third.as_bytes().to_vec(),
			action_id: action.as_bytes().to_vec(),
		};
		let payload = p::EventPayload {
			record: Some(Record::CapabilityRequirement(p::CapabilityRequirement {
				bucket_id: bucket.as_bytes().to_vec(),
				capability: "range".into(),
				operation: "GetObject".into(),
				required_evidence: vec!["functional_positive".into()],
				reason: "first_use".into(),
				first_seen_clock: Some(clock),
				..Default::default()
			})),
		};
		let mut event = p::JournalEvent {
			installation_id: db.context.installation.as_bytes().to_vec(),
			producer_site_id: third.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			sequence: i as u64 + 1,
			event_id: action.as_bytes().to_vec(),
			schema_version: 2,
			min_reader_version: 2,
			payload_bytes: payload.encode_to_vec(),
			..Default::default()
		};
		event.envelope_sha256 = p::wire::envelope_hash(&event).unwrap();
		events.push(event.encode_to_vec());
	}
	let result = p::receive::accept(
		&db.pool,
		db.context,
		third,
		&p::EventBatch { events },
		std::time::Duration::from_secs(14 * 86400),
	)
	.await
	.unwrap();
	assert!(matches!(result.result, Some(p::batch_result::Result::Ack(_))));
	assert_eq!(p::apply::pending_batch(&db.pool, db.context, &db.keyring).await.unwrap(), 1);
	let manifest = snapshot::export(&db.pool, &request(&db)).await.unwrap();
	let origin = manifest.origin_coverage.iter().find(|c| c.producer_site_id == third.as_bytes()).unwrap();
	assert_eq!((origin.received_through, origin.applied_through), (2, 0));
	let records = event_payloads(&db, &manifest).await;
	assert_eq!(records.len(), 2);
	assert!(records.iter().all(|(h, _)| h.producer_site_id == third.as_bytes()));
	assert!(records.iter().any(|(h, _)| h.sequence == 2 && h.source_applied));
	assert!(records.iter().any(|(h, _)| h.sequence == 1 && !h.source_applied));
}

#[tokio::test]
async fn p13_export_contains_cipher_envelopes_and_no_provider_plaintext() {
	let (db, _service, _bucket, profile, _sources) = super::cache::setup().await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	p::config::capture(&tx, &db.keyring, "credentials", profile, Uuid::new_v4()).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let mut req = request(&db);
	req.limits.chunk_bytes = 1024;
	let manifest = snapshot::export(&db.pool, &req).await.unwrap();
	assert!(manifest.required_key_ids.contains(&db.keyring.active.to_string()));
	assert!(manifest.total_chunks > 1, "an atomic configuration group may span chunks");
	for (_, payload) in event_payloads(&db, &manifest).await {
		assert!(
			!payload
				.windows(b"P13-synthetic-provider-canary".len())
				.any(|w| w == b"P13-synthetic-provider-canary")
		);
	}
}
#[tokio::test]
async fn p13_export_uses_one_mvcc_view_and_preserves_unpublished_bytes() {
	let db = Database::fresh(true).await;
	let original = Uuid::new_v4();
	let bytes = append(&db, original).await;
	let mut reader = db.pool.get().await.unwrap();
	let tx = reader
		.build_transaction()
		.isolation_level(IsolationLevel::RepeatableRead)
		.read_only(true)
		.start()
		.await
		.unwrap();
	tx.query_one("SELECT pg_current_snapshot()::text", &[]).await.unwrap();
	let later = Uuid::new_v4();
	append(&db, later).await;
	let manifest = snapshot::export_view(&tx, &db.pool, &request(&db), 1).await.unwrap();
	assert_eq!((manifest.format_version, manifest.schema_version, manifest.min_reader_version), (2, 3, 3));
	assert_eq!(manifest.barrier_sequence, 0, "no publication is invented for committed unpublished facts");
	let mut seen_original = false;
	let mut seen_later = false;
	for n in 0..manifest.total_chunks {
		let chunk = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), n)
			.await
			.unwrap()
			.unwrap();
		assert_eq!(chunk.record_payloads.len(), chunk.header_payloads.len());
		for (raw, header) in chunk.record_payloads.iter().zip(&chunk.header_payloads) {
			let h = p::SnapshotRecordHeader::decode(header.as_slice()).unwrap();
			if h.record_type == p::SnapshotRecordType::SnapshotEventFact as i32 {
				seen_original |= h.identity == original.as_bytes();
				seen_later |= h.identity == later.as_bytes();
				if h.identity == original.as_bytes() {
					assert_eq!(raw, &bytes);
					assert!(!h.sequence_known);
				}
			}
		}
	}
	assert!(seen_original);
	assert!(!seen_later, "a later committed row must not leak into the snapshot");
	tx.commit().await.unwrap();
}
#[tokio::test]
async fn p13_export_capacity_failure_never_publishes_a_partial_manifest() {
	let db = Database::fresh(true).await;
	append(&db, Uuid::new_v4()).await;
	let mut req = request(&db);
	req.limits.staging_bytes = 1;
	let error = snapshot::export(&db.pool, &req).await.unwrap_err();
	assert_eq!(error, s3_hydra::state::StateError::Peer("SNAPSHOT_CAPACITY_EXCEEDED"));
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.snapshot_manifest WHERE lifecycle='complete'", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
	assert_eq!(c.projection_generation(), Some(1));
}
