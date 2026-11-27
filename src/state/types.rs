use super::{Result, StateError};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[derive(Clone, PartialEq, Eq)]
pub struct ObjectKey(Vec<u8>);
impl ObjectKey {
	pub fn new(bytes: Vec<u8>) -> Result<Self> {
		if bytes.is_empty() || bytes.len() > 1024 || std::str::from_utf8(&bytes).is_err() {
			return Err(StateError::Configuration);
		}
		Ok(Self(bytes))
	}
	pub fn bytes(&self) -> &[u8] {
		&self.0
	}
	pub fn hash(&self) -> Vec<u8> {
		Sha256::digest(&self.0).to_vec()
	}
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationKind {
	Put,
	Delete,
	DeleteVersion,
	Metadata,
}
impl OperationKind {
	pub(crate) fn sql(self) -> &'static str {
		match self {
			Self::Put => "put",
			Self::Delete => "delete",
			Self::DeleteVersion => "delete_version",
			Self::Metadata => "metadata",
		}
	}
}
pub struct Prepare {
	pub id: Uuid,
	pub bucket: Uuid,
	pub key: ObjectKey,
	pub site: Uuid,
	pub owner: Uuid,
	pub kind: OperationKind,
	pub request_digest: [u8; 32],
	pub expected_parents: Vec<Uuid>,
}
#[derive(Clone, Debug)]
pub struct Lease {
	pub operation: Uuid,
	pub bucket: Uuid,
	pub(crate) key: Vec<u8>,
	pub owner: Uuid,
	pub token: i64,
	pub dispatch_token: i64,
}
#[derive(Debug, PartialEq, Eq)]
pub enum DurableOutcome {
	Prepared,
	Indeterminate,
	MetadataCommitted(Uuid),
	Failed,
}

/// PG metadata receipt only. It is not evidence of a completed native S3 write.
pub struct MetadataDecision {
	pub revision: Uuid,
	pub logical_version: Uuid,
	pub bytes_count: Option<i64>,
	pub sha256: Option<[u8; 32]>,
	pub event_id: Uuid,
	pub repair_sources: Vec<Uuid>,
}

#[derive(Clone, Debug)]
pub struct JobLease {
	pub id: Uuid,
	pub owner: Uuid,
	pub token: i64,
	pub attempt: i64,
}

pub struct Event<'a> {
	pub id: Uuid,
	pub producer: Uuid,
	pub kind: &'a str,
	pub payload: &'a [u8],
}
