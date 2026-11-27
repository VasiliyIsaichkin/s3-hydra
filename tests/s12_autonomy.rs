#![deny(unsafe_code)]

use prost::Message;
use s3_hydra::replication::{self as p, wire};
use uuid::Uuid;

#[path = "s12/admission.rs"]
mod admission;
#[path = "s12/control.rs"]
mod control;
#[path = "s12/control_order.rs"]
mod control_order;
#[path = "s12/heads.rs"]
mod heads;
#[path = "s12/hints.rs"]
mod hints;
#[path = "s12/multipart.rs"]
mod multipart;
#[path = "s12/namespaces.rs"]
mod namespaces;
#[path = "s12/native.rs"]
mod native;
#[path = "s12/native_dispatch.rs"]
mod native_dispatch;
#[path = "s12/object_order.rs"]
mod object_order;
#[path = "s12/origin.rs"]
mod origin;
#[path = "s12/policy.rs"]
mod policy;
#[path = "s12/projection_revisions.rs"]
mod projection_revisions;
#[path = "s12/source_identity.rs"]
mod source_identity;
#[path = "s11/support.rs"]
#[allow(dead_code)] // P12 intentionally shares only the PG/keyring subset of P11 fixtures.
mod support;

fn envelope(schema: u32) -> p::JournalEvent {
	let site = Uuid::new_v4();
	let action = Uuid::new_v4();
	p::JournalEvent {
		installation_id: Uuid::new_v4().as_bytes().to_vec(),
		producer_site_id: site.as_bytes().to_vec(),
		journal_epoch: Uuid::new_v4().as_bytes().to_vec(),
		sequence: 1,
		event_id: action.as_bytes().to_vec(),
		schema_version: schema,
		min_reader_version: schema,
		payload_bytes: p::EventPayload {
			record: Some(p::event_payload::Record::CapabilityRequirement(p::CapabilityRequirement {
				bucket_id: Uuid::new_v4().as_bytes().to_vec(),
				capability: "range".into(),
				operation: "GetObject".into(),
				required_evidence: vec!["functional_positive".into()],
				reason: "first_use".into(),
				first_seen_clock: Some(p::Clock {
					utc_ms: 1,
					logical_counter: 0,
					site_id: site.as_bytes().to_vec(),
					action_id: action.as_bytes().to_vec(),
				}),
				..Default::default()
			})),
		}
		.encode_to_vec(),
		envelope_sha256: vec![],
	}
}

#[test]
fn p12_live_v2_and_immutable_v1() {
	for schema in [1, 2] {
		let mut event = envelope(schema);
		event.envelope_sha256 = wire::envelope_hash(&event).expect("stored v1 and live v2 must both validate");
		assert!(wire::decode_event(&event.encode_to_vec()).is_ok());
		let stored = event.encode_to_vec();
		assert_eq!(p::JournalEvent::decode(stored.as_slice()).unwrap().encode_to_vec(), stored);
	}
	assert!(wire::envelope_hash(&envelope(3)).is_err());
}

#[test]
fn p12_v1_cannot_smuggle_v2_semantics() {
	let mut event = envelope(1);
	event.payload_bytes = p::EventPayload {
		record: Some(p::event_payload::Record::PrimaryChange(p::PrimaryChange {
			action_id: event.event_id.clone(),
			primary_site_id: event.producer_site_id.clone(),
			clock: Some(p::Clock {
				utc_ms: 1,
				logical_counter: 0,
				site_id: event.producer_site_id.clone(),
				action_id: event.event_id.clone(),
			}),
		})),
	}
	.encode_to_vec();
	event.envelope_sha256 = wire::envelope_hash(&event).unwrap();
	assert!(wire::validate(&event).is_err(), "a mandatory v2 record cannot use a v1 reader contract");
}

#[test]
fn p12_v2_frontiers_are_bounded_before_allocation() {
	for count in [32, 33] {
		let mut event = envelope(2);
		event.payload_bytes = p::EventPayload {
			record: Some(p::event_payload::Record::HeadResolution(p::HeadResolution {
				input_frontier: vec![p::OriginPosition::default(); count],
				..Default::default()
			})),
		}
		.encode_to_vec();
		event.envelope_sha256 = wire::envelope_hash(&event).unwrap();
		assert_eq!(wire::validate(&event).is_ok(), count == 32);
	}
}
