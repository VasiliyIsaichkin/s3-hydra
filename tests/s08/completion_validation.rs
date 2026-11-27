use super::{data, support::Fixture};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use uuid::Uuid;

#[tokio::test]
async fn t08_complete_rejects_invalid_manifests_conditions_and_unselected_xml_checksums() {
	Box::pin(validation()).await;
}

async fn validation() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, native) = data::source(&f, bucket, 0).await;
	let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), source, 0, 0).await.unwrap();
	let mut probe = s3_hydra::sources::probe::Probe {
		native: &native,
		journal: &journal,
		evidence: Vec::new(),
	};
	let checked = probe.multipart("unused").await;
	probe.cleanup().await.unwrap();
	checked.unwrap();
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-validation-{}", Uuid::new_v4());
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let mut parts = Vec::new();
	for number in [1, 2] {
		let got = sdk
			.upload_part()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.part_number(number)
			.body(vec![number as u8; 1048576].into())
			.send()
			.await
			.unwrap();
		parts.push(CompletedPart::builder().part_number(number).e_tag(got.e_tag().unwrap()).build());
	}
	for (parts, code) in [
		(Vec::new(), "InvalidRequest"),
		(vec![parts[1].clone(), parts[0].clone()], "InvalidPartOrder"),
		(parts.clone(), "EntityTooSmall"),
		(vec![CompletedPart::builder().part_number(1).e_tag("\"wrong\"").build()], "InvalidPart"),
		(
			vec![
				CompletedPart::builder()
					.part_number(1)
					.e_tag(parts[0].e_tag().unwrap())
					.checksum_sha256("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
					.build(),
			],
			"InvalidRequest",
		),
	] {
		let error = sdk
			.complete_multipart_upload()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(parts)).build())
			.send()
			.await
			.unwrap_err();
		assert_eq!(error.code(), Some(code));
	}
	let denied = sdk
		.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.if_match("\"missing-current-head\"")
		.multipart_upload(CompletedMultipartUpload::builder().parts(parts[0].clone()).build())
		.send()
		.await
		.unwrap_err();
	assert_eq!(denied.code(), Some("PreconditionFailed"));
	let id = Uuid::parse_str(&upload).unwrap();
	// The native preflight rejection is settled asynchronously; Abort must wait
	// for the durable release, rather than rely on a random delay.
	tokio::time::timeout(std::time::Duration::from_secs(4), async {
		loop {
			let open: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT state IN ('open','paused') FROM multipart_upload WHERE logical_upload_id=$1", &[&id])
				.await
				.unwrap()
				.get(0);
			if open {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	})
	.await
	.unwrap();
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	f.stop().await;
}
