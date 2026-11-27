use super::checksum::{Algorithm, Contract, Value};
use aws_sdk_s3::{operation::complete_multipart_upload::builders::CompleteMultipartUploadFluentBuilder, types::builders::CompletedPartBuilder};

macro_rules! set {
	($builder:ident,$value:ident) => {
		match $value.contract.algorithm {
			Algorithm::CRC32 => $builder.checksum_crc32(&$value.value),
			Algorithm::CRC32C => $builder.checksum_crc32_c(&$value.value),
			Algorithm::CRC64NVME => $builder.checksum_crc64_nvme(&$value.value),
			Algorithm::SHA1 => $builder.checksum_sha1(&$value.value),
			Algorithm::SHA256 => $builder.checksum_sha256(&$value.value),
			Algorithm::SHA512 => $builder.checksum_sha512(&$value.value),
			Algorithm::MD5 => $builder.checksum_md5(&$value.value),
			Algorithm::XXHASH64 => $builder.checksum_xxhash64(&$value.value),
			Algorithm::XXHASH3 => $builder.checksum_xxhash3(&$value.value),
			Algorithm::XXHASH128 => $builder.checksum_xxhash128(&$value.value),
		}
	};
}
pub fn part(builder: CompletedPartBuilder, value: Option<&Value>) -> CompletedPartBuilder {
	match value {
		Some(value) => set!(builder, value),
		None => builder,
	}
}
pub fn complete(builder: CompleteMultipartUploadFluentBuilder, value: Option<&Value>) -> CompleteMultipartUploadFluentBuilder {
	match value {
		Some(value) => {
			let builder = builder.checksum_type(aws_sdk_s3::types::ChecksumType::from(value.contract.kind.wire()));
			set!(builder, value)
		}
		None => builder,
	}
}

pub fn complete_receipt(
	output: &aws_sdk_s3::operation::complete_multipart_upload::CompleteMultipartUploadOutput,
	contract: Option<&Contract>,
) -> Option<Value> {
	let contract = contract?;
	let value = match contract.algorithm {
		Algorithm::CRC32 => output.checksum_crc32(),
		Algorithm::CRC32C => output.checksum_crc32_c(),
		Algorithm::CRC64NVME => output.checksum_crc64_nvme(),
		Algorithm::SHA1 => output.checksum_sha1(),
		Algorithm::SHA256 => output.checksum_sha256(),
		Algorithm::SHA512 => output.checksum_sha512(),
		Algorithm::MD5 => output.checksum_md5(),
		Algorithm::XXHASH64 => output.checksum_xxhash64(),
		Algorithm::XXHASH3 => output.checksum_xxhash3(),
		Algorithm::XXHASH128 => output.checksum_xxhash128(),
	}?;
	Some(Value {
		contract: contract.clone(),
		value: value.into(),
	})
}
