use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Properties {
	pub content_type: Option<String>,
	pub content_encoding: Option<String>,
	pub content_disposition: Option<String>,
	pub cache_control: Option<String>,
	pub metadata: std::collections::HashMap<String, String>,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct PayloadFacts {
	pub size: i64,
	pub sha256: Vec<u8>,
	pub etag: String,
	pub properties: Properties,
}
pub struct VerifiedReplica {
	pub verification_token: Option<i64>,
	pub attempt: Uuid,
	pub source: Uuid,
	pub native_version: Option<String>,
	pub native_etag: String,
	pub config_generation: i64,
	pub credential_generation: i64,
}
pub struct MutationReceipt {
	pub operation: Uuid,
	pub revision: Uuid,
	pub version_id: Option<String>,
	pub etag: String,
	pub modified: s3s::dto::Timestamp,
}
pub fn unavailable<E>(_: E) -> s3s::S3Error {
	s3s::s3_error!(ServiceUnavailable)
}
