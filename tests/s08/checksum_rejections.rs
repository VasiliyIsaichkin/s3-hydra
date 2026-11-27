use super::{data, support::Fixture};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{ChecksumAlgorithm, ChecksumType, CompletedMultipartUpload, CompletedPart},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use s3_hydra::{
	objects::checksum::Contract,
	sources::{journal::Journal, probe::Probe},
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[tokio::test]
async fn t08_checksum_rejects_bad_manifest_header_type_and_numbers_before_native_complete() {
	Box::pin(rejects()).await;
}

async fn rejects() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, native) = data::source(&f, bucket, 0).await;
	for name in ["SHA256", "CRC32"] {
		let contract = Contract::parse(name, Some(if name == "CRC32" { "FULL_OBJECT" } else { "COMPOSITE" })).unwrap();
		let journal = Journal::start(f.state.pool.clone(), source, 0, 0).await.unwrap();
		let mut probe = Probe {
			native: &native,
			journal: &journal,
			evidence: Vec::new(),
		};
		probe.multipart_checksum(&contract).await.unwrap();
		probe.cleanup().await.unwrap();
	}
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	for name in ["SHA256", "CRC32"] {
		let key = format!("t08-checksum-reject-{}", Uuid::new_v4());
		native
			.client
			.put_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.body(b"old-native-object".to_vec().into())
			.send()
			.await
			.unwrap();
		let upload = sdk
			.create_multipart_upload()
			.bucket(bucket.to_string())
			.key(&key)
			.checksum_algorithm(ChecksumAlgorithm::from(name))
			.checksum_type(ChecksumType::from(if name == "CRC32" { "FULL_OBJECT" } else { "COMPOSITE" }))
			.send()
			.await
			.unwrap()
			.upload_id
			.unwrap();
		let bytes = b"checksum-body".to_vec();
		let sha = STANDARD.encode(Sha256::digest(&bytes));
		let part = sdk
			.upload_part()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.part_number(1)
			.checksum_algorithm(ChecksumAlgorithm::from(name))
			.body(bytes.clone().into())
			.send()
			.await
			.unwrap();
		let mut selected = CompletedPart::builder().part_number(1).e_tag(part.e_tag.unwrap());
		if name == "SHA256" {
			selected = selected.checksum_sha256(&sha);
		}
		let selected = selected.build();
		let manifest = CompletedMultipartUpload::builder().parts(selected.clone()).build();
		let bad = if name == "SHA256" {
			"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=-1"
		} else {
			"AAAAAA=="
		};
		let request = sdk
			.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.multipart_upload(manifest.clone());
		let error = if name == "SHA256" {
			request.checksum_sha256(bad).send().await.unwrap_err()
		} else {
			request.checksum_crc32(bad).send().await.unwrap_err()
		};
		assert_eq!(error.code(), Some("BadDigest"));
		if name == "SHA256" {
			for (field, code) in [(0, "BadDigest"), (1, "InvalidRequest"), (2, "InvalidPart"), (3, "InvalidRequest")] {
				let xml = match field {
					0 => CompletedMultipartUpload::builder()
						.parts(
							CompletedPart::builder()
								.part_number(1)
								.e_tag(selected.e_tag().unwrap())
								.checksum_sha256("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
								.build(),
						)
						.build(),
					2 => CompletedMultipartUpload::builder()
						.parts(CompletedPart::builder().part_number(1).e_tag(selected.e_tag().unwrap()).build())
						.build(),
					_ => manifest.clone(),
				};
				let mut r = sdk
					.complete_multipart_upload()
					.bucket(bucket.to_string())
					.key(&key)
					.upload_id(&upload)
					.multipart_upload(xml);
				if field == 1 {
					r = r.checksum_type(ChecksumType::FullObject);
				}
				if field == 3 {
					r = r.checksum_sha256("eA==-1");
				}
				assert_eq!(r.send().await.unwrap_err().code(), Some(code));
			}
			let p = sdk
				.upload_part()
				.bucket(bucket.to_string())
				.key(&key)
				.upload_id(&upload)
				.part_number(2)
				.checksum_algorithm(ChecksumAlgorithm::Sha256)
				.body(bytes.into())
				.send()
				.await
				.unwrap();
			let error = sdk
				.complete_multipart_upload()
				.bucket(bucket.to_string())
				.key(&key)
				.upload_id(&upload)
				.multipart_upload(
					CompletedMultipartUpload::builder()
						.parts(CompletedPart::builder().part_number(2).e_tag(p.e_tag.unwrap()).checksum_sha256(&sha).build())
						.build(),
				)
				.send()
				.await
				.unwrap_err();
			assert_eq!(error.code(), Some("InvalidPartOrder"));
		}
		let raw = native
			.client
			.get_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes();
		assert_eq!(raw.as_ref(), b"old-native-object");
		let id = Uuid::parse_str(&upload).unwrap();
		let attempts: i64 = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM mutation_attempt WHERE operation_id=(SELECT completion_operation_id FROM multipart_upload WHERE logical_upload_id=$1)",
				&[&id],
			)
			.await
			.unwrap()
			.get(0);
		assert_eq!(attempts, 0, "all rejected checksum forms precede publication grants");
		sdk.abort_multipart_upload()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(upload)
			.send()
			.await
			.unwrap();
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
}
