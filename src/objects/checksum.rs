use base64::{Engine, engine::general_purpose::STANDARD};
use s3s::{
	S3Result,
	checksum::ChecksumHasher,
	crypto::{Checksum as _, Crc32, Crc32c, Crc64Nvme, Md5, Sha1, Sha256, Sha512, XxHash3, XxHash64, XxHash128},
	dto::*,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Algorithm {
	CRC32,
	CRC32C,
	CRC64NVME,
	SHA1,
	SHA256,
	SHA512,
	MD5,
	XXHASH64,
	XXHASH3,
	XXHASH128,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
	FullObject,
	Composite,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contract {
	pub algorithm: Algorithm,
	pub kind: Kind,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Value {
	pub contract: Contract,
	pub value: String,
}

impl Contract {
	pub fn parse(algorithm: &str, kind: Option<&str>) -> S3Result<Self> {
		let algorithm = Algorithm::parse(algorithm)?;
		let kind = match kind {
			None if algorithm == Algorithm::CRC64NVME => Kind::FullObject,
			None | Some("COMPOSITE") => Kind::Composite,
			Some("FULL_OBJECT") => Kind::FullObject,
			_ => return Err(s3s::s3_error!(InvalidRequest)),
		};
		if (kind == Kind::FullObject && algorithm.crc().is_none()) || (kind == Kind::Composite && algorithm == Algorithm::CRC64NVME) {
			return Err(s3s::s3_error!(InvalidRequest));
		}
		Ok(Self { algorithm, kind })
	}
	pub fn hasher(&self) -> ChecksumHasher {
		self.algorithm.hasher()
	}
	pub fn finish(&self, parts: &[(String, i64)]) -> S3Result<Value> {
		if parts.is_empty() || parts.len() > 10000 {
			return Err(s3s::s3_error!(InvalidPart));
		}
		let value = if self.kind == Kind::Composite {
			let mut h = self.hasher();
			for (value, length) in parts {
				if *length < 0 {
					return Err(s3s::s3_error!(InvalidPart));
				}
				h.update(&self.algorithm.decode(value)?);
			}
			format!("{}-{}", self.algorithm.get(&h.finalize()).expect("selected hasher"), parts.len())
		} else {
			let algorithm = self.algorithm.crc().ok_or_else(|| s3s::s3_error!(InvalidRequest))?;
			let mut crc = 0;
			for (index, (value, length)) in parts.iter().enumerate() {
				if *length < 0 {
					return Err(s3s::s3_error!(InvalidPart));
				}
				let bytes = self.algorithm.decode(value)?;
				let mut full = [0_u8; 8];
				full[8 - bytes.len()..].copy_from_slice(&bytes);
				let next = u64::from_be_bytes(full);
				crc = if index == 0 {
					next
				} else {
					crc_fast::checksum_combine(algorithm, crc, next, *length as u64)
				};
			}
			STANDARD.encode(&crc.to_be_bytes()[8 - self.algorithm.size()..])
		};
		Ok(Value { contract: self.clone(), value })
	}
}
impl Kind {
	pub fn wire(self) -> &'static str {
		match self {
			Self::FullObject => "FULL_OBJECT",
			Self::Composite => "COMPOSITE",
		}
	}
}
impl Algorithm {
	pub const ALL: [Self; 10] = [
		Self::CRC32,
		Self::CRC32C,
		Self::CRC64NVME,
		Self::SHA1,
		Self::SHA256,
		Self::SHA512,
		Self::MD5,
		Self::XXHASH64,
		Self::XXHASH3,
		Self::XXHASH128,
	];
	pub fn parse(value: &str) -> S3Result<Self> {
		Self::ALL.into_iter().find(|a| a.name() == value).ok_or_else(|| s3s::s3_error!(InvalidRequest))
	}
	pub fn name(self) -> &'static str {
		match self {
			Self::CRC32 => "CRC32",
			Self::CRC32C => "CRC32C",
			Self::CRC64NVME => "CRC64NVME",
			Self::SHA1 => "SHA1",
			Self::SHA256 => "SHA256",
			Self::SHA512 => "SHA512",
			Self::MD5 => "MD5",
			Self::XXHASH64 => "XXHASH64",
			Self::XXHASH3 => "XXHASH3",
			Self::XXHASH128 => "XXHASH128",
		}
	}
	pub fn size(self) -> usize {
		match self {
			Self::CRC32 | Self::CRC32C => 4,
			Self::CRC64NVME | Self::XXHASH64 | Self::XXHASH3 => 8,
			Self::SHA1 => 20,
			Self::SHA256 => 32,
			Self::SHA512 => 64,
			Self::MD5 | Self::XXHASH128 => 16,
		}
	}
	pub fn decode(self, value: &str) -> S3Result<Vec<u8>> {
		let bytes = STANDARD.decode(value).map_err(|_| s3s::s3_error!(InvalidRequest))?;
		if bytes.len() != self.size() || STANDARD.encode(&bytes) != value {
			return Err(s3s::s3_error!(InvalidRequest));
		}
		Ok(bytes)
	}
	fn crc(self) -> Option<crc_fast::CrcAlgorithm> {
		match self {
			Self::CRC32 => Some(crc_fast::CrcAlgorithm::Crc32IsoHdlc),
			Self::CRC32C => Some(crc_fast::CrcAlgorithm::Crc32Iscsi),
			Self::CRC64NVME => Some(crc_fast::CrcAlgorithm::Crc64Nvme),
			_ => None,
		}
	}
	pub fn hasher(self) -> ChecksumHasher {
		let mut h = ChecksumHasher::default();
		match self {
			Self::CRC32 => h.crc32 = Some(Crc32::new()),
			Self::CRC32C => h.crc32c = Some(Crc32c::new()),
			Self::CRC64NVME => h.crc64nvme = Some(Crc64Nvme::new()),
			Self::SHA1 => h.sha1 = Some(Sha1::new()),
			Self::SHA256 => h.sha256 = Some(Sha256::new()),
			Self::SHA512 => h.sha512 = Some(Sha512::new()),
			Self::MD5 => h.md5 = Some(Md5::new()),
			Self::XXHASH64 => h.xxhash64 = Some(XxHash64::new()),
			Self::XXHASH3 => h.xxhash3 = Some(XxHash3::new()),
			Self::XXHASH128 => h.xxhash128 = Some(XxHash128::new()),
		};
		h
	}
	pub fn get(self, checksum: &impl Fields) -> Option<&str> {
		checksum.values().into_iter().find_map(|(a, v)| if a == self { v } else { None })
	}
}

pub trait Fields {
	fn values(&self) -> [(Algorithm, Option<&str>); 10];
	fn set_checksum(&mut self, value: &Value);
	fn selected(&self, algorithm: Algorithm) -> S3Result<Option<String>> {
		let mut result = None;
		for (a, v) in self.values() {
			if let Some(v) = v {
				if a != algorithm {
					return Err(s3s::s3_error!(InvalidRequest));
				}
				algorithm.decode(v)?;
				result = Some(v.to_owned());
			}
		}
		Ok(result)
	}
}
macro_rules! fields {
	($($ty:ty),+) => {$(impl Fields for $ty {
		fn values(&self)->[(Algorithm,Option<&str>);10] { [
			(Algorithm::CRC32,self.checksum_crc32.as_deref()),(Algorithm::CRC32C,self.checksum_crc32c.as_deref()),(Algorithm::CRC64NVME,self.checksum_crc64nvme.as_deref()),
			(Algorithm::SHA1,self.checksum_sha1.as_deref()),(Algorithm::SHA256,self.checksum_sha256.as_deref()),(Algorithm::SHA512,self.checksum_sha512.as_deref()),
			(Algorithm::MD5,self.checksum_md5.as_deref()),(Algorithm::XXHASH64,self.checksum_xxhash64.as_deref()),(Algorithm::XXHASH3,self.checksum_xxhash3.as_deref()),(Algorithm::XXHASH128,self.checksum_xxhash128.as_deref())] }
		fn set_checksum(&mut self, value:&Value) { let target=match value.contract.algorithm {
			Algorithm::CRC32=>&mut self.checksum_crc32,Algorithm::CRC32C=>&mut self.checksum_crc32c,Algorithm::CRC64NVME=>&mut self.checksum_crc64nvme,
			Algorithm::SHA1=>&mut self.checksum_sha1,Algorithm::SHA256=>&mut self.checksum_sha256,Algorithm::SHA512=>&mut self.checksum_sha512,
			Algorithm::MD5=>&mut self.checksum_md5,Algorithm::XXHASH64=>&mut self.checksum_xxhash64,Algorithm::XXHASH3=>&mut self.checksum_xxhash3,Algorithm::XXHASH128=>&mut self.checksum_xxhash128}; *target=Some(value.value.clone()); }
	})+};
}
fields!(
	Checksum,
	PutObjectInput,
	UploadPartInput,
	UploadPartOutput,
	CompletedPart,
	CompleteMultipartUploadInput,
	CompleteMultipartUploadOutput,
	Part,
	GetObjectOutput,
	HeadObjectOutput,
	CopyPartResult
);

impl Contract {
	pub fn feature(&self) -> String {
		format!("checksum_{}_{}_stream", self.algorithm.name().to_lowercase(), self.kind.wire().to_lowercase())
	}
}

pub(crate) async fn require(service: &super::ObjectService, bucket: uuid::Uuid, contract: &Contract) -> S3Result<()> {
	let feature = contract.feature();
	let rows=service.pools.foreground.get().await.map_err(super::model::unavailable)?.query(
		"SELECT e.state FROM bucket_source b JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id LEFT JOIN capability_evidence e ON e.source_id=s.id AND e.config_generation=s.config_generation AND e.credential_generation=c.generation AND e.operation='MultipartChecksum' AND e.feature=$2 AND e.evidence_level='functional_positive_negative' WHERE b.bucket_id=$1 AND b.desired_enabled AND b.applied_state IN ('active','initializing','blocked')", &[&bucket,&feature]).await.map_err(super::model::unavailable)?;
	if rows.is_empty() {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	for row in rows {
		match row.get::<_, Option<String>>(0).as_deref() {
			Some("supported") => {}
			Some("unsupported") => return Err(s3s::s3_error!(NotImplemented)),
			Some("forbidden") => return Err(s3s::s3_error!(AccessDenied)),
			_ => return Err(s3s::s3_error!(ServiceUnavailable)),
		}
	}
	super::capabilities::require(service, bucket, &feature, "MultipartChecksum", "functional_positive_negative").await
}

pub(crate) async fn load(service: &super::ObjectService, revision: uuid::Uuid) -> S3Result<Option<Value>> {
	service
		.pools
		.foreground
		.get()
		.await
		.map_err(super::model::unavailable)?
		.query_one("SELECT logical_checksum FROM object_revision WHERE id=$1", &[&revision])
		.await
		.map_err(super::model::unavailable)?
		.get::<_, Option<serde_json::Value>>(0)
		.map(serde_json::from_value)
		.transpose()
		.map_err(super::model::unavailable)
}

#[cfg(test)]
mod tests {
	use super::*;
	use base64::{Engine, engine::general_purpose::STANDARD};
	#[test]
	fn all_ten_empty_vectors_and_wire_fields_are_exact() {
		// Published empty-message vectors (FIPS/RFC1321/xxHash reference);
		// CRC empty result is zero for the three S3 polynomials.
		let vectors = [
			("CRC32", "00000000"),
			("CRC32C", "00000000"),
			("CRC64NVME", "0000000000000000"),
			("SHA1", "da39a3ee5e6b4b0d3255bfef95601890afd80709"),
			("SHA256", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
			(
				"SHA512",
				"cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e",
			),
			("MD5", "d41d8cd98f00b204e9800998ecf8427e"),
			("XXHASH64", "ef46db3751d8e999"),
			("XXHASH3", "2d06800538d394c2"),
			("XXHASH128", "99aa06d3014798d86001c324468d497f"),
		];
		for (name, expected) in vectors {
			let c = Contract::parse(name, None).unwrap();
			let actual = c.hasher().finalize();
			let encoded = c.algorithm.get(&actual).unwrap();
			let decoded = c.algorithm.decode(encoded).unwrap();
			assert_eq!(decoded.iter().map(|b| format!("{b:02x}")).collect::<String>(), expected, "{name}");
			let mut wire = CompleteMultipartUploadOutput::default();
			wire.set_checksum(&Value {
				contract: c.clone(),
				value: encoded.into(),
			});
			assert_eq!(c.algorithm.get(&wire), Some(encoded));
			assert_eq!(wire.values().iter().filter(|(_, v)| v.is_some()).count(), 1);
		}
	}
	#[test]
	fn crc_full_object_is_combined_before_publication_including_empty_tail() {
		for name in ["CRC32", "CRC32C", "CRC64NVME"] {
			let c = Contract::parse(name, Some("FULL_OBJECT")).unwrap();
			let mut parts = Vec::new();
			for bytes in [b"1234".as_slice(), b"56789", b""] {
				let mut h = c.hasher();
				h.update(bytes);
				let sum = h.finalize();
				let value = match name {
					"CRC32" => sum.checksum_crc32,
					"CRC32C" => sum.checksum_crc32c,
					_ => sum.checksum_crc64nvme,
				}
				.unwrap();
				parts.push((value, bytes.len() as i64));
			}
			let expected = match name {
				"CRC32" => "cbf43926",
				"CRC32C" => "e3069283",
				_ => "ae8b14860a799888",
			};
			let actual = STANDARD
				.decode(c.finish(&parts).unwrap().value)
				.unwrap()
				.iter()
				.map(|b| format!("{b:02x}"))
				.collect::<String>();
			assert_eq!(actual, expected);
		}
	}
	#[test]
	fn composite_uses_binary_digests_and_does_not_hash_part_count() {
		// Independently generated by Bun node:crypto SHA256, not s3s hashers.
		let c = Contract::parse("SHA256", None).unwrap();
		let parts = [
			("ypeBEsobvcr6wjGzmiPcTaeG7/gUfE5yuYB3ha/uSLs=".to_owned(), 1),
			("PiPoFgA5WUoziU9lZOGxNIu9egCI1CxKy3PurtWcAJ0=".to_owned(), 1),
		];
		assert_eq!(c.finish(&parts).unwrap().value, "5aAf7hTg7VxIcU8iGA8lrYNltT+XefedxKPX6Tlj+Uo=-2");
	}
	#[test]
	fn checksum_contract_rejects_unsupported_kind_and_malformed_part_digest() {
		assert!(Contract::parse("CRC64NVME", Some("COMPOSITE")).is_err());
		assert!(Contract::parse("SHA256", Some("FULL_OBJECT")).is_err());
		assert!(Contract::parse("BOGUS", None).is_err());
		let c = Contract::parse("SHA256", None).unwrap();
		assert!(c.finish(&[("eA==".into(), 1)]).is_err());
	}
}
