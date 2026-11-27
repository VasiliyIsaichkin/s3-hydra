use prost::Message;
use s3_hydra::replication::{self as p, wire};

fn event() -> p::JournalEvent {
	let payload = p::EventPayload {
		record: Some(p::event_payload::Record::CapabilityRequirement(p::CapabilityRequirement {
			bucket_id: vec![5; 16],
			capability: "range".into(),
			operation: "GetObject".into(),
			required_evidence: vec!["functional_positive".into()],
			reason: "first_use".into(),
			evidence_revision_id: vec![],
			first_seen_clock: Some(p::Clock {
				utc_ms: 123,
				logical_counter: 3,
				site_id: vec![2; 16],
				action_id: vec![4; 16],
			}),
		})),
	}
	.encode_to_vec();
	let mut event = p::JournalEvent {
		installation_id: vec![1; 16],
		producer_site_id: vec![2; 16],
		journal_epoch: vec![3; 16],
		sequence: 7,
		event_id: vec![4; 16],
		schema_version: 1,
		min_reader_version: 1,
		payload_bytes: payload,
		envelope_sha256: vec![],
	};
	event.envelope_sha256 = wire::envelope_hash(&event).unwrap();
	event
}

#[test]
fn p11_envelope_hash_versions_and_wire_bounds() {
	let valid = event();
	let hex: String = valid.envelope_sha256.iter().map(|b| format!("{b:02x}")).collect();
	assert_eq!(
		hex, "6a0df4f757f99fbee352f1c5a59f40516541a50e1ca6836504eef74e9dfba26e",
		"independent Bun encoder/SHA256 vector"
	);
	assert!(wire::validate(&valid).is_ok());
	let mut changed = valid.clone();
	changed.payload_bytes[5] ^= 1;
	assert!(wire::validate(&changed).is_err());
	changed = valid.clone();
	changed.producer_site_id[0] ^= 1;
	assert!(wire::validate(&changed).is_err());
	changed = valid.clone();
	changed.min_reader_version = 2;
	assert!(wire::envelope_hash(&changed).is_err());
	let batch = p::EventBatch { events: vec![Vec::new(); 100] }.encode_to_vec();
	assert!(wire::batch_bounds(&batch).is_ok());
	assert!(wire::batch_bounds(&p::EventBatch { events: vec![Vec::new(); 101] }.encode_to_vec()).is_err());
	let mut repeated = Vec::new();
	for _ in 0..2 {
		repeated.push(10);
		repeated.extend_from_slice(&[batch.len() as u8 | 128, (batch.len() >> 7) as u8]);
		repeated.extend_from_slice(&batch);
	}
	assert!(
		wire::journal_bounds(&repeated).is_err(),
		"repeated oneof batch must not bypass allocation preflight"
	);
	assert!(wire::batch_bounds(&[10, 255, 255, 255, 255, 127]).is_err());
	assert!(wire::batch_bounds(&[0]).is_err());
	#[derive(prost::Message)]
	struct PreviousBatch {
		#[prost(message, repeated, tag = "1")]
		events: Vec<p::JournalEvent>,
	}
	assert_eq!(
		PreviousBatch { events: vec![valid.clone()] }.encode_to_vec(),
		p::EventBatch {
			events: vec![valid.encode_to_vec()]
		}
		.encode_to_vec(),
		"message->raw bytes preserves the original field1 wire"
	);
	let mut raw = valid.encode_to_vec();
	raw.extend_from_slice(&[0x98, 0x06, 0x01]);
	let envelope = p::EventBatch { events: vec![raw.clone()] }.encode_to_vec();
	let decoded = p::EventBatch::decode(envelope.as_slice()).unwrap();
	assert_eq!(decoded.events[0], raw, "unknown envelope fields survive ingress exactly");
	let mut excessive = valid.clone();
	excessive.payload_bytes = p::EventPayload {
		record: Some(p::event_payload::Record::ObjectCommit(p::ObjectCommit {
			properties: vec![p::Property::default(); 129],
			..Default::default()
		})),
	}
	.encode_to_vec();
	excessive.envelope_sha256 = wire::envelope_hash(&excessive).unwrap();
	assert!(
		wire::validate(&excessive).is_err(),
		"nested repeated fields need preflight limits before prost allocation"
	);
	let mut malformed = valid.clone();
	malformed.event_id.pop();
	assert!(wire::validate(&malformed).is_err());
	let mut too_big = valid.clone();
	too_big.payload_bytes = vec![0; wire::MAX_EVENT + 1];
	assert!(wire::envelope_hash(&too_big).is_err());
	assert!(wire::batch_bounds(&vec![0; wire::MAX_MESSAGE + 1]).is_err());
	for variant in [
		"independent-hash",
		"uuid-bytes",
		"minimum-reader",
		"event-count",
		"message-size",
		"payload-size",
		"malformed",
	] {
		super::support::evidence(&format!("T11-WIRE:{variant}"));
	}
}
