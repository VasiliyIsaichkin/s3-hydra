use super::{cache, support::Database};
use prost::Message;
use s3_hydra::{
	objects::{model::Properties, state},
	recovery::snapshot::{self, ExportRequest, Limits},
	replication::{self as p},
	state::native_receipts,
};
use uuid::Uuid;

async fn records(db: &Database) -> Vec<(p::SnapshotRecordHeader, Vec<u8>)> {
	let request = ExportRequest {
		context: db.context,
		operation: Uuid::new_v4(),
		recipient: db.secondary,
		worker: Uuid::new_v4(),
		limits: Limits::default(),
	};
	let manifest = snapshot::export(&db.pool, &request).await.unwrap();
	let mut records = Vec::new();
	for number in 0..manifest.total_chunks {
		let chunk = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), number)
			.await
			.unwrap()
			.unwrap();
		for (header, payload) in chunk.header_payloads.into_iter().zip(chunk.record_payloads) {
			records.push((p::SnapshotRecordHeader::decode(header.as_slice()).unwrap(), payload));
		}
	}
	records
}

#[tokio::test]
async fn p13_snapshot_carries_inert_auxiliary_native_intents_and_receipts() {
	use s3_hydra::state::auxiliary_receipts::{self as receipts, Key};
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let generation = receipts::guard(&tx, Some(1)).await.unwrap();
	let key = Key {
		kind: "create",
		subject: Uuid::new_v4(),
		source: Uuid::new_v4(),
		ordinal: 0,
	};
	receipts::prepare(&tx, key, generation, &serde_json::json!({"config":1,"credential":1,"key":"exact + %.jpg"}))
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	receipts::record(&db.pool, key, &serde_json::json!({"phase":"open","nativeUpload":"owned-native-id"}))
		.await
		.unwrap();
	let rows = records(&db).await;
	assert!(
		rows.iter()
			.any(|(h, p)| h.record_type == 15 && String::from_utf8_lossy(p).contains("exact + %.jpg")),
		"snapshot must preserve unresolved auxiliary dispatch scope"
	);
	assert!(
		rows.iter()
			.any(|(h, p)| h.record_type == 16 && String::from_utf8_lossy(p).contains("receipt_hash")),
		"snapshot must preserve independent raw auxiliary result as inert evidence"
	);
}

#[tokio::test]
async fn p13_snapshot_contains_control_frontier_and_initial_assignment_history() {
	let (db, _service, _bucket, profile, _sources) = cache::setup().await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	p::config::capture(&tx, &db.keyring, "credentials", profile, Uuid::new_v4()).await.unwrap();
	tx.commit().await.unwrap();
	assert!(c.query_one("SELECT count(*) FROM control_action", &[]).await.unwrap().get::<_, i64>(0) > 0);
	drop(c);
	let records = records(&db).await;
	assert!(
		records.iter().any(|(h, _)| h.record_type == 3),
		"blocked/applied control state must survive independently of delivery cursors"
	);
	assert!(records.iter().any(|(h, _)| h.record_type == 4), "management ordinals are recovery state");
	assert!(
		records.iter().any(|(h, _)| h.record_type == 12),
		"the initial assignment is causal context even without a published promotion"
	);
}

#[tokio::test]
async fn p13_snapshot_preserves_native_unknowns_receipts_and_zero_part_mpu() {
	let (db, service, bucket, _profile, sources) = cache::setup().await;
	let lease = state::prepare(&service, bucket, "pending.jpg", [9; 32]).await.unwrap();
	let attempt = state::attempt(&service, &lease, &sources[0]).await.unwrap();
	let facts = serde_json::json!({"size":3,"sha256":vec![4u8;32],"etag":"\"p13\"","properties":Properties::default()});
	let mut c = db.pool.get().await.unwrap();
	c.execute(
		"UPDATE mutation_attempt SET request_phase='publish_dispatched',expected_native_state=$2 WHERE id=$1",
		&[&attempt, &facts],
	)
	.await
	.unwrap();
	let principal = Uuid::new_v4();
	let upload = Uuid::new_v4();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO s3_principal(id,label,state) VALUES($1,'p13-mpu','active')", &[&principal])
		.await
		.unwrap();
	tx.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,state,metadata,policy_context,expected_parents,anchor_sources,checksum_contract) VALUES($1,$2,$3,$4,'open',$5,'{}','{}','{}',$6)", &[&upload,&bucket,&&b"empty-parts.jpg"[..],&principal,&serde_json::to_value(Properties::default()).unwrap(),&serde_json::json!({"algorithm":"CRC32","kind":"COMPOSITE"})]).await.unwrap();
	p::capture_multipart::session(&tx, db.context, upload).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	native_receipts::record(
		&db.pool,
		attempt,
		lease.operation,
		sources[0].id,
		"put",
		&serde_json::json!({"facts":facts,"nativeEtag":"native","nativeVersion":null}),
	)
	.await
	.unwrap();
	let records = records(&db).await;
	assert!(
		records.iter().any(|(h, _)| h.record_type == 5 && h.identity == lease.operation.as_bytes()),
		"local pending operation must be an inert recovery obligation"
	);
	assert!(
		records.iter().any(|(h, _)| h.record_type == 6 && h.identity == attempt.as_bytes()),
		"unknown physical dispatch must survive"
	);
	assert!(
		records.iter().any(|(h, _)| h.record_type == 7),
		"the independent raw native receipt must survive"
	);
	assert!(records.iter().filter(|(h,_)|h.record_type==1).any(|(_,bytes)|matches!(p::EventPayload::decode(bytes.as_slice()).unwrap().record,Some(p::event_payload::Record::MultipartSession(s)) if s.upload_id==upload.as_bytes()&&s.completed_part_revision_ids.is_empty()&&s.checksum_contract.is_some())));
}
