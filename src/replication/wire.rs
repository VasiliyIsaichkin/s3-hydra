use super::{EventPayload, JournalEvent};
use prost::Message;
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub const MAX_EVENT: usize = 262144;
pub const MAX_MESSAGE: usize = 1048576;
pub const MAX_EVENTS: usize = 100;
pub const PROTOCOL_VERSION: u32 = 3;

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("{0}")]
pub struct Invalid(pub &'static str);

pub fn uuid(bytes: &[u8]) -> Result<Uuid, Invalid> {
	let id = Uuid::from_slice(bytes).map_err(|_| Invalid("INVALID_UUID"))?;
	if id.is_nil() {
		return Err(Invalid("INVALID_UUID"));
	}
	Ok(id)
}

pub fn envelope_hash(event: &JournalEvent) -> Result<Vec<u8>, Invalid> {
	for id in [&event.installation_id, &event.producer_site_id, &event.journal_epoch, &event.event_id] {
		uuid(id)?;
	}
	if event.sequence == 0 || event.sequence > i64::MAX as u64 || !matches!((event.schema_version, event.min_reader_version), (1, 1) | (2, 2) | (3, 3)) {
		return Err(Invalid("UNSUPPORTED_EVENT_VERSION_OR_SEQUENCE"));
	}
	if event.payload_bytes.is_empty() || event.payload_bytes.len() > MAX_EVENT {
		return Err(Invalid("EVENT_SIZE_LIMIT"));
	}
	let mut hash = Sha256::new();
	hash.update(b"s3-hydra-event-v1\0");
	for id in [&event.installation_id, &event.producer_site_id, &event.journal_epoch] {
		hash.update(id);
	}
	hash.update(event.sequence.to_be_bytes());
	hash.update(&event.event_id);
	hash.update(event.schema_version.to_be_bytes());
	hash.update(event.min_reader_version.to_be_bytes());
	hash.update(Sha256::digest(&event.payload_bytes));
	Ok(hash.finalize().to_vec())
}

pub fn validate(event: &JournalEvent) -> Result<EventPayload, Invalid> {
	if envelope_hash(event)? != event.envelope_sha256 {
		return Err(Invalid("ENVELOPE_HASH_MISMATCH"));
	}
	validate_payload(&event.payload_bytes, event.schema_version, event.min_reader_version)
}
pub fn validate_payload(bytes: &[u8], schema: u32, reader: u32) -> Result<EventPayload, Invalid> {
	if !matches!((schema, reader), (1, 1) | (2, 2) | (3, 3)) || bytes.is_empty() || bytes.len() > MAX_EVENT {
		return Err(Invalid("UNSUPPORTED_EVENT_VERSION_OR_SIZE"));
	}
	let mut record_count = 0;
	fields(bytes, |tag, wire, data| {
		if (1..=21).contains(&tag) {
			if tag == 21 && schema < 3 {
				return Err(Invalid("UNSUPPORTED_EVENT_VERSION_OR_SIZE"));
			}
			if wire != 2 {
				return Err(Invalid("INVALID_RECORD_WIRE"));
			}
			record_count += 1;
			record_bounds(tag, data)?;
		}
		Ok(())
	})?;
	if record_count != 1 {
		return Err(Invalid("INVALID_RECORD_COUNT"));
	}
	let value = EventPayload::decode(bytes).map_err(|_| Invalid("INVALID_EVENT_PAYLOAD"))?;
	if value.record.is_none() {
		return Err(Invalid("UNKNOWN_RECORD"));
	}
	if schema == 1 {
		use super::event_payload::Record;
		let v2 = match value.record.as_ref() {
			Some(Record::PrimaryChange(_)) => true,
			Some(Record::MultipartOwnership(_)) => true,
			Some(Record::PolicyBarrier(_)) => true,
			Some(Record::MultipartSession(v)) => v.owner_epoch != 0 || !v.owner_site_id.is_empty() || v.dispatch_closed || !v.transfer_id.is_empty(),
			Some(Record::MultipartSource(v)) => v.owner_epoch != 0 || !v.config_identity.is_empty() || !v.credential_identity.is_empty(),
			Some(Record::MultipartPart(v)) => v.owner_epoch != 0 || !v.config_identity.is_empty() || !v.credential_identity.is_empty(),
			Some(Record::ResolutionReceipt(v)) => v.clock.is_some() || !v.site_id.is_empty(),
			Some(Record::ConfigMutation(v)) => v.control.is_some(),
			Some(Record::HeadProjection(v)) => v.contract_version != 0 || v.dependencies.iter().any(|d| !d.producer_site_id.is_empty()),
			Some(Record::VersionProjection(v)) => v.contract_version != 0,
			Some(Record::CatalogReady(v)) => v.contract_version != 0,
			Some(Record::SourceReadiness(v)) => {
				!v.config_identity.is_empty() || !v.credential_identity.is_empty() || v.dependencies.iter().any(|d| !d.producer_site_id.is_empty())
			}
			Some(Record::CapabilityEvidence(v)) => !v.config_identity.is_empty() || !v.credential_identity.is_empty(),
			_ => false,
		};
		if v2 {
			return Err(Invalid("V2_REQUIRES_MIN_READER_2"));
		}
	}
	Ok(value)
}

/// Count repeated fields before prost allocates their vectors. Unknown optional
/// tags remain skippable; a required new shape needs a higher min-reader.
fn record_bounds(kind: u32, bytes: &[u8]) -> Result<(), Invalid> {
	let maximum = match kind {
		1 => 27,
		2 => 16,
		3 => 13,
		4 => 30,
		5 => 28,
		6 => 10,
		7 => 9,
		8 => 6,
		9 => 7,
		10 => 14,
		11 => 12,
		12 => 16,
		13 => 8,
		14 => 6,
		15 => 10,
		16 => 9,
		17 => 9,
		18 => 3,
		19 => 9,
		20 => 10,
		21 => 4,
		_ => 0,
	};
	let mut counts = [0usize; 32];
	fields(bytes, |tag, _, data| {
		if tag > maximum {
			return Ok(());
		}
		let limit = match (kind, tag) {
			(1, 6 | 23) | (4, 11 | 15) | (7, 4) | (15, 9) => 64,
			(7, 9) | (8, 4) => 32,
			(1, 13) | (4, 9) | (11, 5) => 128,
			(4, 26) => 10000,
			(9, 4) => 32,
			(11, 10) | (15, 6) => 256,
			_ => 1,
		};
		counts[tag as usize] += 1;
		if counts[tag as usize] > limit {
			return Err(Invalid("NESTED_FIELD_LIMIT"));
		}
		if kind == 6 && tag == 3 {
			record_bounds(1, data)?;
		}
		if kind == 3 && tag == 13 {
			let mut positions = 0;
			fields(data, |field, _, _| {
				if field == 2 {
					positions += 1;
				}
				if positions > 32 {
					return Err(Invalid("CONTROL_CONTEXT_LIMIT"));
				}
				Ok(())
			})?;
		}
		Ok(())
	})
}

pub fn batch_bounds(bytes: &[u8]) -> Result<(), Invalid> {
	if bytes.len() > MAX_MESSAGE {
		return Err(Invalid("MESSAGE_SIZE_LIMIT"));
	}
	let mut count = 0;
	fields(bytes, |tag, kind, event| {
		if tag == 1 {
			count += 1;
			if kind != 2 || count > MAX_EVENTS {
				return Err(Invalid("BATCH_EVENT_LIMIT"));
			}
			fields(event, |field, wire, payload| {
				if field == 8 && (wire != 2 || payload.len() > MAX_EVENT) {
					return Err(Invalid("EVENT_SIZE_LIMIT"));
				}
				Ok(())
			})?;
		}
		Ok(())
	})
}

pub fn journal_bounds(bytes: &[u8]) -> Result<(), Invalid> {
	let mut outcomes = 0;
	fields(bytes, |tag, wire, payload| {
		if tag == 1 || tag == 2 {
			outcomes += 1;
			if outcomes > 1 {
				return Err(Invalid("REPEATED_JOURNAL_RESULT"));
			}
		}
		if tag == 1 {
			if wire != 2 {
				return Err(Invalid("INVALID_BATCH_WIRE"));
			}
			batch_bounds(payload)?;
		}
		Ok(())
	})
}

pub fn decode_event(raw: &[u8]) -> Result<(JournalEvent, EventPayload), Invalid> {
	if raw.len() > MAX_MESSAGE {
		return Err(Invalid("MESSAGE_SIZE_LIMIT"));
	}
	let mut seen = [false; 10];
	fields(raw, |tag, _, _| {
		if (1..=9).contains(&tag) {
			if seen[tag as usize] {
				return Err(Invalid("REPEATED_ENVELOPE_FIELD"));
			}
			seen[tag as usize] = true;
		}
		Ok(())
	})?;
	let event = JournalEvent::decode(raw).map_err(|_| Invalid("INVALID_ENVELOPE"))?;
	let payload = validate(&event)?;
	Ok((event, payload))
}

/// Allocation-free preflight; prost remains the authoritative protobuf decoder.
pub fn fields(mut input: &[u8], mut field: impl FnMut(u32, u8, &[u8]) -> Result<(), Invalid>) -> Result<(), Invalid> {
	while !input.is_empty() {
		let key = varint(&mut input)?;
		let tag = u32::try_from(key >> 3).map_err(|_| Invalid("INVALID_PROTOBUF_TAG"))?;
		if tag == 0 || tag > 536870911 {
			return Err(Invalid("INVALID_PROTOBUF_TAG"));
		}
		let wire = (key & 7) as u8;
		let data = match wire {
			0 => {
				let before = input;
				varint(&mut input)?;
				&before[..before.len() - input.len()]
			}
			1 => take(&mut input, 8)?,
			2 => {
				let size = usize::try_from(varint(&mut input)?).map_err(|_| Invalid("INVALID_PROTOBUF_LENGTH"))?;
				take(&mut input, size)?
			}
			5 => take(&mut input, 4)?,
			_ => return Err(Invalid("INVALID_PROTOBUF_WIRE")),
		};
		field(tag, wire, data)?;
	}
	Ok(())
}
fn take<'a>(input: &mut &'a [u8], size: usize) -> Result<&'a [u8], Invalid> {
	if size > input.len() {
		return Err(Invalid("TRUNCATED_PROTOBUF"));
	}
	let (value, rest) = input.split_at(size);
	*input = rest;
	Ok(value)
}
fn varint(input: &mut &[u8]) -> Result<u64, Invalid> {
	let mut result = 0;
	for shift in (0..70).step_by(7) {
		let byte = *take(input, 1)?.first().ok_or(Invalid("TRUNCATED_PROTOBUF"))?;
		if shift == 63 && byte > 1 {
			return Err(Invalid("PROTOBUF_INTEGER_OVERFLOW"));
		}
		result |= u64::from(byte & 127) << shift;
		if byte & 128 == 0 {
			return Ok(result);
		}
	}
	Err(Invalid("PROTOBUF_INTEGER_OVERFLOW"))
}
