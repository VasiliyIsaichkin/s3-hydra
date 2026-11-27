use super::{
	control::{control, tcp},
	data,
	support::Fixture,
};
use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumMode, ChecksumType, CompletedMultipartUpload, CompletedPart};
use s3_hydra::{
	objects::checksum::{Algorithm, Contract, Kind},
	sources::{journal::Journal, probe::Probe},
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[tokio::test]
async fn t08_checksum_native_matrix_and_logical_receipt_survive_repair() {
	Box::pin(checksums()).await;
}

async fn checksums() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let mut matrix = Vec::new();
	let mut common = Vec::new();
	for algorithm in Algorithm::ALL {
		for kind in [Kind::FullObject, Kind::Composite] {
			let Ok(contract) = Contract::parse(algorithm.name(), Some(kind.wire())) else {
				continue;
			};
			let mut supported = true;
			for (source, native) in &sources {
				let journal = Journal::start(f.state.pool.clone(), *source, 0, 0).await.unwrap();
				let mut p = Probe {
					native,
					journal: &journal,
					evidence: Vec::new(),
				};
				p.safety().await.unwrap();
				let result = p.multipart_checksum(&contract).await;
				p.cleanup().await.unwrap();
				let state: String = f
					.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT state FROM capability_evidence WHERE source_id=$1 AND operation='MultipartChecksum' AND feature=$2",
						&[source, &contract.feature()],
					)
					.await
					.unwrap()
					.get(0);
				supported &= state == "supported";
				matrix.push(
					serde_json::json!({"algorithm":algorithm.name(),"type":kind.wire(),"source":source,"state":state,"error":result.err().map(|e|e.code),"cleanup":"clean"}),
				);
			}
			if supported {
				common.push(contract);
			}
		}
	}
	let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let directory = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
		.join(".local/results")
		.join(manifest["runId"].as_str().unwrap());
	std::fs::write(directory.join("p08-checksum-native-matrix.json"), serde_json::to_vec_pretty(&matrix).unwrap()).unwrap();
	assert_eq!(matrix.len(), 24, "12 legal algorithm/type forms on each fixture");
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	for contract in &common {
		let key = format!("t08-checksum-{}", Uuid::new_v4());
		let bytes = b"multipart-checksum-one-part".to_vec();
		let upload = sdk
			.create_multipart_upload()
			.bucket(bucket.to_string())
			.key(&key)
			.checksum_algorithm(ChecksumAlgorithm::from(contract.algorithm.name()))
			.checksum_type(ChecksumType::from(contract.kind.wire()))
			.send()
			.await
			.unwrap()
			.upload_id
			.unwrap();
		let repair_case = contract.algorithm == Algorithm::SHA256;
		if repair_case {
			tcp("edge-B", false).await;
		}
		let part = sdk
			.upload_part()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.part_number(1)
			.checksum_algorithm(ChecksumAlgorithm::from(contract.algorithm.name()))
			.body(bytes.clone().into())
			.send()
			.await
			.unwrap();
		if repair_case {
			tcp("edge-B", true).await;
		}
		let mut h = contract.hasher();
		h.update(&bytes);
		let sum = h.finalize();
		let part_sum = contract.algorithm.get(&sum).unwrap().to_owned();
		let expected = contract.finish(&[(part_sum.clone(), bytes.len() as i64)]).unwrap();
		let listed = sdk.list_parts().bucket(bucket.to_string()).key(&key).upload_id(&upload).send().await.unwrap();
		assert_eq!(listed.parts().len(), 1);
		let mut p = CompletedPart::builder().part_number(1).e_tag(part.e_tag().unwrap());
		p = match contract.algorithm {
			Algorithm::CRC32 => p.checksum_crc32(&part_sum),
			Algorithm::CRC32C => p.checksum_crc32_c(&part_sum),
			Algorithm::CRC64NVME => p.checksum_crc64_nvme(&part_sum),
			Algorithm::SHA1 => p.checksum_sha1(&part_sum),
			Algorithm::SHA256 => p.checksum_sha256(&part_sum),
			Algorithm::SHA512 => p.checksum_sha512(&part_sum),
			Algorithm::MD5 => p.checksum_md5(&part_sum),
			Algorithm::XXHASH64 => p.checksum_xxhash64(&part_sum),
			Algorithm::XXHASH3 => p.checksum_xxhash3(&part_sum),
			Algorithm::XXHASH128 => p.checksum_xxhash128(&part_sum),
		};
		let completed = sdk
			.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.checksum_type(ChecksumType::from(contract.kind.wire()))
			.multipart_upload(CompletedMultipartUpload::builder().parts(p.build()).build())
			.send()
			.await
			.unwrap();
		if repair_case {
			tokio::time::timeout(std::time::Duration::from_secs(20),async{loop{
				let ready:bool=f.state.pool.get().await.unwrap().query_one("SELECT count(*)=2 FROM replica_state r JOIN multipart_upload u ON u.result_revision_id=r.revision_id WHERE u.logical_upload_id=$1 AND r.state='verified'",&[&Uuid::parse_str(&upload).unwrap()]).await.unwrap().get(0);
				if ready {break;}tokio::time::sleep(std::time::Duration::from_millis(20)).await;
			}}).await.unwrap();
			for index in [0, 1] {
				assert_eq!(control("restart", serde_json::json!({"index":index})).await, 200);
			}
			tcp("edge-A", false).await;
			let got = sdk
				.get_object()
				.bucket(bucket.to_string())
				.key(&key)
				.checksum_mode(ChecksumMode::Enabled)
				.send()
				.await
				.unwrap();
			assert_eq!(got.checksum_sha256(), Some(expected.value.as_str()));
			assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), bytes);
			tcp("edge-A", true).await;
		}
		let head = sdk
			.head_object()
			.bucket(bucket.to_string())
			.key(&key)
			.checksum_mode(ChecksumMode::Enabled)
			.send()
			.await
			.unwrap();
		let row = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT r.logical_checksum,r.sha256 FROM object_revision r JOIN multipart_upload u ON u.result_revision_id=r.id WHERE u.logical_upload_id=$1",
				&[&Uuid::parse_str(&upload).unwrap()],
			)
			.await
			.unwrap();
		assert_eq!(row.get::<_, serde_json::Value>(0)["value"], expected.value);
		assert_eq!(row.get::<_, Vec<u8>>(1), Sha256::digest(&bytes).to_vec());
		match contract.algorithm {
			Algorithm::SHA256 => {
				assert_eq!(head.checksum_sha256(), Some(expected.value.as_str()));
				assert_eq!(completed.checksum_sha256(), Some(expected.value.as_str()));
			}
			Algorithm::CRC32 => assert_eq!(head.checksum_crc32(), Some(expected.value.as_str())),
			_ => {}
		}
		let range = sdk
			.get_object()
			.bucket(bucket.to_string())
			.key(&key)
			.range("bytes=0-3")
			.checksum_mode(ChecksumMode::Enabled)
			.send()
			.await
			.unwrap();
		assert!(range.checksum_sha256().is_none());
	}
	let supported = common.iter().map(|c| format!("{}/{}", c.algorithm.name(), c.kind.wire())).collect::<Vec<_>>();
	f.stop().await;
	assert!(
		common.iter().any(|c| c.algorithm == Algorithm::SHA256),
		"fixture must prove at least SHA256, actual common={supported:?}"
	);
}
