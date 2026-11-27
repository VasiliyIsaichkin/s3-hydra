//! Controlled damaged private metadata; no guards are disabled and no S3 is called.
use super::support::Database;
use prost::Message;
use s3_hydra::{
	recovery::snapshot::{self, ExportRequest, Limits, codec},
	replication as p,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

async fn install_base(db: &Database, records: Vec<(Uuid, Uuid, i32, Vec<u8>)>, bad_index: bool) {
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	let id = Uuid::new_v4();
	let mut entries = records;
	entries.sort_by_key(|a| (a.2, a.0, a.1));
	let mut chunk = p::SnapshotChunk {
		snapshot_id: id.as_bytes().to_vec(),
		format_version: 2,
		previous_chain_sha256: vec![0; 32],
		..Default::default()
	};
	let mut index = codec::index_hasher();
	let mut bytes = 0;
	for (producer, identity, kind, payload) in entries {
		let hash = Sha256::digest(&payload).to_vec();
		let h = p::SnapshotRecordHeader {
			record_type: kind,
			identity: identity.as_bytes().to_vec(),
			producer_site_id: producer.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			wire_schema: 3,
			min_reader: 3,
			payload_sha256: hash.clone(),
			fragments: 1,
			whole_payload_sha256: hash,
			whole_payload_bytes: payload.len() as u64,
			source_applied: true,
			application_state: "applied".into(),
			..Default::default()
		}
		.encode_to_vec();
		codec::index_record(&mut index, &h, &payload);
		bytes += h.len() + payload.len();
		chunk.header_payloads.push(h);
		chunk.record_payloads.push(payload);
	}
	chunk.sha256 = codec::chunk_hash(&chunk).unwrap();
	chunk.chain_sha256 = codec::chain_hash(&chunk.previous_chain_sha256, &chunk.sha256).unwrap();
	let mut m = p::SnapshotManifest {
		snapshot_id: id.as_bytes().to_vec(),
		installation_id: db.context.installation.as_bytes().to_vec(),
		source_site_id: db.context.site.as_bytes().to_vec(),
		journal_epoch: epoch.as_bytes().to_vec(),
		format_version: 2,
		schema_version: 3,
		min_reader_version: 3,
		source_generation: 1,
		total_chunks: 1,
		record_count: chunk.record_payloads.len() as u64,
		metadata_bytes: bytes as u64,
		record_index_sha256: index.finalize().to_vec(),
		final_chunk_chain_sha256: chunk.chain_sha256.clone(),
		..Default::default()
	};
	if bad_index {
		m.record_index_sha256[0] ^= 1;
	}
	m.manifest_sha256 = codec::manifest_hash(&m).unwrap();
	c.execute("INSERT INTO hydra.snapshot_manifest(id,site_id,epoch,barrier,schema_version,chunks,protected_frontier,lifecycle,direction,format_version,source_generation,manifest_bytes) VALUES($1,$2,$3,0,3,'{}','{}','complete','export',2,1,$4)", &[&id,&db.context.site,&epoch,&m.encode_to_vec()]).await.unwrap();
	c.execute(
		"INSERT INTO hydra.snapshot_chunk(snapshot_id,number,canonical_bytes,chunk_hash,chain_hash) VALUES($1,0,$2,$3,$4)",
		&[&id, &chunk.encode_to_vec(), &chunk.sha256, &chunk.chain_sha256],
	)
	.await
	.unwrap();
	c.execute(
		"INSERT INTO hydra.snapshot_pin(snapshot_id,kind,pin_id) VALUES($1,'semantic_base',$2)",
		&[&id, &Uuid::new_v4()],
	)
	.await
	.unwrap();
}

async fn export(db: &Database) -> s3_hydra::state::Result<p::SnapshotManifest> {
	snapshot::export(
		&db.pool,
		&ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: db.secondary,
			worker: Uuid::new_v4(),
			limits: Limits::default(),
		},
	)
	.await
}

#[tokio::test]
async fn p13_reexport_rejects_a_semantic_base_with_a_bad_declared_index() {
	let db = Database::fresh(true).await;
	let c = db.pool.get().await.unwrap();
	let r = c
		.query_one("SELECT name,peer_address,deleted,desired_revision FROM site WHERE id=$1", &[&db.context.site])
		.await
		.unwrap();
	let site = p::SnapshotSiteFact {
		site_id: db.context.site.as_bytes().to_vec(),
		name: r.get(0),
		peer_address: r.get::<_, Option<String>>(1).unwrap_or_default(),
		deleted: r.get(2),
		desired_revision: r.get::<_, i64>(3) as u64,
	};
	drop(c);
	install_base(&db, vec![(db.context.site, db.context.site, 2, site.encode_to_vec())], true).await;
	assert!(
		export(&db).await.is_err(),
		"a valid chunk chain cannot launder a base with the wrong declared record index"
	);
}

#[tokio::test]
async fn p13_reexport_rejects_the_same_event_identity_claimed_by_two_origins() {
	let db = Database::fresh(true).await;
	let id = Uuid::new_v4();
	let (a, _) = db.payload(id);
	let mut b = a.clone();
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut b.record {
		v.first_seen_clock = Some(p::clock::next(db.secondary, id, None).unwrap());
	}
	install_base(
		&db,
		vec![(db.context.site, id, 1, a.encode_to_vec()), (db.secondary, id, 1, b.encode_to_vec())],
		false,
	)
	.await;
	assert!(
		export(&db).await.is_err(),
		"global event IDs cannot be silently skipped by a cross-origin pagination collision"
	);
}

#[tokio::test]
async fn p13_snapshot_pages_retired_site_history_without_counting_it_as_active_origins() {
	let db = Database::fresh(true).await;
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"INSERT INTO site(id,name,peer_address,deleted) SELECT gen_random_uuid(),'retired-'||n,'https://localhost:1',true FROM generate_series(1,129) n",
			&[],
		)
		.await
		.unwrap();
	let manifest = export(&db)
		.await
		.expect("retired author identities must survive without exhausting the active peer limit");
	let id = Uuid::from_slice(&manifest.snapshot_id).unwrap();
	let c = db.pool.get().await.unwrap();
	let actual: i64 = c
		.query_one(
			"SELECT count(*) FROM hydra.snapshot_record_index WHERE snapshot_id=$1 AND record_type=2",
			&[&id],
		)
		.await
		.unwrap()
		.get(0);
	let expected: i64 = c.query_one("SELECT count(*) FROM site", &[]).await.unwrap().get(0);
	assert_eq!(actual, expected, "all historical site facts are required, not just the first bounded page");
	assert!(manifest.origin_coverage.len() <= 32);
}
