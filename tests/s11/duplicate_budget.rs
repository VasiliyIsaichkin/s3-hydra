use super::support::Database;
use prost::Message;
use s3_hydra::replication::{self as p, receive};
use sha2::{Digest, Sha256};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn p11_duplicate_identity_lookup_stays_metadata_only() {
	let db = Database::fresh(true).await;
	let epoch = Uuid::new_v4();
	let source = Uuid::new_v4();
	let mut ids = Vec::new();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	for sequence in 1..=200i64 {
		let id = Uuid::new_v4();
		ids.push(id);
		let clock = p::clock::next(db.context.site, id, None).unwrap();
		let payload = p::EventPayload {
			record: Some(p::event_payload::Record::CapabilityEvidence(p::CapabilityEvidence {
				source_id: source.as_bytes().to_vec(),
				feature: "reading".into(),
				operation: "GetObject".into(),
				state: "supported".into(),
				evidence_level: "functional_positive".into(),
				safe_reason: "x".repeat(190000),
				limits_json: b"{}".to_vec(),
				fact_revision: 1,
				clock: Some(clock),
				..Default::default()
			})),
		}
		.encode_to_vec();
		let mut event = p::JournalEvent {
			installation_id: db.context.installation.as_bytes().to_vec(),
			producer_site_id: db.context.site.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			sequence: sequence as u64,
			event_id: id.as_bytes().to_vec(),
			schema_version: 1,
			min_reader_version: 1,
			payload_bytes: payload.clone(),
			..Default::default()
		};
		event.envelope_sha256 = p::wire::envelope_hash(&event).unwrap();
		tx.execute("INSERT INTO inbox_event(sender_site,epoch,sequence,event_id,payload_hash,state,canonical_bytes,payload_bytes,envelope_hash,wire_schema,min_reader,record_kind) VALUES($1,$2,$3,$4,$5,'received',$6,$7,$8,1,1,'capability_evidence')",&[&db.context.site,&epoch,&sequence,&id,&Sha256::digest(&payload).to_vec(),&event.encode_to_vec(),&payload,&event.envelope_sha256]).await.unwrap();
	}
	tx.execute(
		"INSERT INTO peer_state(remote_site_id,remote_epoch,received_seq,mode) VALUES($1,$2,200,'connected')",
		&[&db.context.site, &epoch],
	)
	.await
	.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let mut batch = p::EventBatch::default();
	for i in 0..100 {
		let id = ids[100 + i];
		let (payload, _) = db.payload(id);
		let mut event = p::JournalEvent {
			installation_id: db.context.installation.as_bytes().to_vec(),
			producer_site_id: db.context.site.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			sequence: (i + 1) as u64,
			event_id: id.as_bytes().to_vec(),
			schema_version: 1,
			min_reader_version: 1,
			payload_bytes: payload.encode_to_vec(),
			..Default::default()
		};
		event.envelope_sha256 = p::wire::envelope_hash(&event).unwrap();
		batch.events.push(event.encode_to_vec());
	}
	assert!(batch.encoded_len() < 1048576);
	let result = receive::accept(
		&db.pool,
		p::journal::Context {
			site: db.secondary,
			..db.context
		},
		db.context.site,
		&batch,
		Duration::from_secs(86400),
	)
	.await;
	let result = result.expect("identity checking must not download the38MiB union of old payloads");
	assert!(
		matches!(result.result,Some(p::batch_result::Result::Problem(p::JournalProblem {code,..})) if code=="EVENT_ID_EQUIVOCATION"||code=="CANONICAL_BYTES_CONFLICT")
	);
}
