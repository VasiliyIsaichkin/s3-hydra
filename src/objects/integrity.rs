use base64::{Engine, engine::general_purpose::STANDARD};
use s3s::{
	S3Result,
	checksum::ChecksumHasher,
	crypto::{Checksum as _, Crc32, Crc32c, Crc64Nvme, Sha1, Sha512, XxHash3, XxHash64, XxHash128},
	dto::{Checksum, PutObjectInput},
};

pub struct Integrity {
	hasher: ChecksumHasher,
	expected: Checksum,
	trailers: Vec<String>,
}
impl Integrity {
	pub fn new(input: &PutObjectInput, trailers: Vec<String>) -> S3Result<Self> {
		let expected = Checksum {
			checksum_crc32: input.checksum_crc32.clone(),
			checksum_crc32c: input.checksum_crc32c.clone(),
			checksum_crc64nvme: input.checksum_crc64nvme.clone(),
			checksum_sha1: input.checksum_sha1.clone(),
			checksum_sha256: input.checksum_sha256.clone(),
			checksum_sha512: input.checksum_sha512.clone(),
			checksum_md5: input.checksum_md5.clone(),
			checksum_xxhash64: input.checksum_xxhash64.clone(),
			checksum_xxhash3: input.checksum_xxhash3.clone(),
			checksum_xxhash128: input.checksum_xxhash128.clone(),
			..Default::default()
		};
		let wanted = |name: &str, value: &Option<String>| value.is_some() || trailers.iter().any(|v| v == name);
		let hasher = ChecksumHasher {
			crc32: wanted("x-amz-checksum-crc32", &expected.checksum_crc32).then(Crc32::new),
			crc32c: wanted("x-amz-checksum-crc32c", &expected.checksum_crc32c).then(Crc32c::new),
			crc64nvme: wanted("x-amz-checksum-crc64nvme", &expected.checksum_crc64nvme).then(Crc64Nvme::new),
			sha1: wanted("x-amz-checksum-sha1", &expected.checksum_sha1).then(Sha1::new),
			sha512: wanted("x-amz-checksum-sha512", &expected.checksum_sha512).then(Sha512::new),
			xxhash64: wanted("x-amz-checksum-xxhash64", &expected.checksum_xxhash64).then(XxHash64::new),
			xxhash3: wanted("x-amz-checksum-xxhash3", &expected.checksum_xxhash3).then(XxHash3::new),
			xxhash128: wanted("x-amz-checksum-xxhash128", &expected.checksum_xxhash128).then(XxHash128::new),
			..Default::default()
		};
		if trailers.len() > 16 || trailers.iter().any(|v| !v.starts_with("x-amz-checksum-")) {
			return Err(s3s::s3_error!(InvalidRequest));
		}
		Ok(Self { hasher, expected, trailers })
	}
	pub fn update(&mut self, bytes: &[u8]) {
		self.hasher.update(bytes);
	}
	pub fn select(&mut self, algorithm: super::checksum::Algorithm) {
		let mut selected = algorithm.hasher();
		macro_rules! enable { ($($field:ident),+) => { $(if self.hasher.$field.is_none() { self.hasher.$field=selected.$field.take(); })+ }; }
		enable!(crc32, crc32c, crc64nvme, sha1, sha512, xxhash64, xxhash3, xxhash128);
	}
	pub fn verify(self, md5: &[u8], sha256: &[u8], trailing: Option<s3s::TrailingHeaders>) -> S3Result<Checksum> {
		let mut actual = self.hasher.finalize();
		actual.checksum_md5 = Some(STANDARD.encode(md5));
		actual.checksum_sha256 = Some(STANDARD.encode(sha256));
		let mut expected = self.expected;
		if !self.trailers.is_empty() {
			let headers = trailing.and_then(|h| h.take()).ok_or_else(|| s3s::s3_error!(InvalidRequest))?;
			for name in self.trailers {
				let value = headers
					.get(&name)
					.and_then(|v| v.to_str().ok())
					.ok_or_else(|| s3s::s3_error!(InvalidRequest))?
					.to_owned();
				let header = match name.as_str() {
					"x-amz-checksum-crc32" => &mut expected.checksum_crc32,
					"x-amz-checksum-crc32c" => &mut expected.checksum_crc32c,
					"x-amz-checksum-crc64nvme" => &mut expected.checksum_crc64nvme,
					"x-amz-checksum-sha1" => &mut expected.checksum_sha1,
					"x-amz-checksum-sha256" => &mut expected.checksum_sha256,
					"x-amz-checksum-sha512" => &mut expected.checksum_sha512,
					"x-amz-checksum-md5" => &mut expected.checksum_md5,
					"x-amz-checksum-xxhash64" => &mut expected.checksum_xxhash64,
					"x-amz-checksum-xxhash3" => &mut expected.checksum_xxhash3,
					"x-amz-checksum-xxhash128" => &mut expected.checksum_xxhash128,
					_ => return Err(s3s::s3_error!(NotImplemented)),
				};
				if header.as_ref().is_some_and(|expected| expected != &value) {
					return Err(s3s::s3_error!(BadDigest));
				}
				*header = Some(value);
			}
		}
		let pairs = [
			(expected.checksum_crc32.as_ref(), actual.checksum_crc32.as_ref()),
			(expected.checksum_crc32c.as_ref(), actual.checksum_crc32c.as_ref()),
			(expected.checksum_crc64nvme.as_ref(), actual.checksum_crc64nvme.as_ref()),
			(expected.checksum_sha1.as_ref(), actual.checksum_sha1.as_ref()),
			(expected.checksum_sha256.as_ref(), actual.checksum_sha256.as_ref()),
			(expected.checksum_sha512.as_ref(), actual.checksum_sha512.as_ref()),
			(expected.checksum_md5.as_ref(), actual.checksum_md5.as_ref()),
			(expected.checksum_xxhash64.as_ref(), actual.checksum_xxhash64.as_ref()),
			(expected.checksum_xxhash3.as_ref(), actual.checksum_xxhash3.as_ref()),
			(expected.checksum_xxhash128.as_ref(), actual.checksum_xxhash128.as_ref()),
		];
		if pairs.into_iter().any(|(expected, actual)| expected.is_some() && expected != actual) {
			return Err(s3s::s3_error!(BadDigest));
		}
		Ok(actual)
	}
}
