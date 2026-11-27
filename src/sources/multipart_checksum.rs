use super::{Error, Result, probe::Probe};
use crate::objects::{
	checksum::{Contract, Value},
	checksum_native,
};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	primitives::ByteStream,
	types::{ChecksumAlgorithm, ChecksumType, CompletedMultipartUpload, CompletedPart},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http_body_util::StreamBody;

fn body(bytes: &[u8]) -> ByteStream {
	ByteStream::from_body_1_x(super::stream_body::SizedBody::new(
		StreamBody::new(futures_util::stream::iter(vec![Ok::<_, std::io::Error>(hyper::body::Frame::data(
			Bytes::copy_from_slice(bytes),
		))])),
		bytes.len() as u64,
	))
}
fn at(stage: &str, code: Option<&str>) -> Error {
	let mut e = Error::native(code);
	e.code = format!("{stage}:{}", e.code);
	e
}
impl Probe<'_> {
	pub async fn multipart_checksum(&mut self, contract: &Contract) -> Result<()> {
		let result = self.checksum_case(contract).await;
		let (state, reason) = match &result {
			Ok(()) => (
				"supported",
				"Create/streamed part and Complete positive; authenticated corrupted stream and bad Complete rejected; old bytes preserved".to_owned(),
			),
			Err(e) => (e.state, e.code.clone()),
		};
		self.record("MultipartChecksum", &contract.feature(), state, "functional_positive_negative", &reason)
			.await?;
		// Lack of a feature is a matrix result, not failure of basic source I/O.
		if result.as_ref().is_err_and(|e| e.state == "unsupported") {
			return Ok(());
		}
		result
	}
	async fn checksum_case(&self, contract: &Contract) -> Result<()> {
		let key = self.key().await?;
		let checksum_client = self.native.checksum_client();
		let c = &checksum_client;
		let bucket = &self.native.descriptor.bucket;
		self.put(&key, b"previous-checksum-probe".to_vec(), None, false).await?;
		// Paired Create control differs only in optional checksum fields. A 400
		// InvalidArgument for a valid S3 algorithm/type then rejects this exact
		// request form; it is not inferred from provider identity or a 403.
		let control_intent = self.journal.intent(&key, "CreateMultipartControl").await?;
		let control = c
			.create_multipart_upload()
			.bucket(bucket)
			.key(&key)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		let control_id = control.upload_id().ok_or_else(|| Error::local("ControlUploadIdMissing"))?;
		self.journal.result(control_intent, None, Some(control_id), true).await?;
		let abort_intent = self.journal.intent(&key, "AbortMultipartControl").await?;
		c.abort_multipart_upload()
			.bucket(bucket)
			.key(&key)
			.upload_id(control_id)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		self.journal.result(abort_intent, None, Some(control_id), true).await?;
		let intent = self.journal.intent(&key, "CreateMultipartUpload").await?;
		let created = c
			.create_multipart_upload()
			.bucket(bucket)
			.key(&key)
			.checksum_algorithm(ChecksumAlgorithm::from(contract.algorithm.name()))
			.checksum_type(ChecksumType::from(contract.kind.wire()))
			.send()
			.await
			.map_err(|e| {
				let mut error = at("Create", e.code());
				if e.code() == Some("InvalidArgument") && e.raw_response().is_some_and(|r| r.status().as_u16() == 400) {
					error.state = "unsupported";
				}
				error
			})?;
		let upload = created.upload_id().ok_or_else(|| Error::local("ChecksumUploadIdMissing"))?;
		self.journal.result(intent, None, Some(upload), true).await?;
		let bytes = b"native-checksum-stream-control";
		let mut hash = contract.hasher();
		hash.update(bytes);
		let sum = hash.finalize();
		let part_value = Value {
			contract: contract.clone(),
			value: contract.algorithm.get(&sum).expect("selected hasher").into(),
		};
		let send = |number| {
			c.upload_part()
				.bucket(bucket)
				.key(&key)
				.upload_id(upload)
				.part_number(number)
				.content_length(bytes.len() as i64)
				.checksum_algorithm(ChecksumAlgorithm::from(contract.algorithm.name()))
				.body(body(bytes))
		};
		let intent = self.journal.intent(&key, "UploadPart").await?;
		let part = send(1).send().await.map_err(|e| at("Part", e.code()))?;
		self.journal.result(intent, None, Some(upload), true).await?;
		let negative = self.journal.intent(&key, "UploadPartNegative").await?;
		let bad = send(2).customize().interceptor(super::checksum_control::CorruptPayload).send().await;
		self.journal.result(negative, None, Some(upload), bad.is_ok()).await?;
		match bad {
			Err(e) if matches!(e.code(), Some("BadDigest" | "ChecksumMismatch" | "XAmzContentChecksumMismatch")) => {}
			Ok(_) => {
				return Err(Error {
					code: "ChecksumStreamIgnored".into(),
					state: "unsupported",
				});
			}
			Err(e) => return Err(Error::native(e.code())),
		}
		let listing = c
			.list_parts()
			.bucket(bucket)
			.key(&key)
			.upload_id(upload)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		if listing.parts().iter().any(|p| p.part_number() == Some(2)) {
			return Err(Error::local("RejectedChecksumPartVisible"));
		}
		let manifest = CompletedMultipartUpload::builder()
			.parts(
				checksum_native::part(
					CompletedPart::builder()
						.part_number(1)
						.e_tag(part.e_tag().ok_or_else(|| Error::local("PartEtagMissing"))?),
					Some(&part_value),
				)
				.build(),
			)
			.build();
		let actual = contract
			.finish(&[(part_value.value, bytes.len() as i64)])
			.map_err(|_| Error::local("ChecksumComputation"))?;
		let mut bad_value = actual.clone();
		let (digest, suffix) = actual
			.value
			.split_once('-')
			.map_or((actual.value.as_str(), String::new()), |(v, n)| (v, format!("-{n}")));
		let mut digest = STANDARD.decode(digest).map_err(|_| Error::local("ChecksumEncoding"))?;
		digest[0] ^= 1;
		bad_value.value = format!("{}{}", STANDARD.encode(digest), suffix);
		let intent = self.journal.intent(&key, "CompleteMultipartNegative").await?;
		let rejected = checksum_native::complete(
			c.complete_multipart_upload()
				.bucket(bucket)
				.key(&key)
				.upload_id(upload)
				.multipart_upload(manifest.clone()),
			Some(&bad_value),
		)
		.send()
		.await;
		self.journal.result(intent, None, Some(upload), rejected.is_ok()).await?;
		match rejected {
			Err(e) if matches!(e.code(), Some("BadDigest" | "ChecksumMismatch" | "XAmzContentChecksumMismatch")) => {}
			Ok(_) => {
				return Err(Error {
					code: "CompleteChecksumIgnored".into(),
					state: "unsupported",
				});
			}
			Err(e) => return Err(Error::native(e.code())),
		}
		if self.get(&key, None).await?.0 != b"previous-checksum-probe" {
			return Err(Error::local("RejectedCompleteChangedCurrent"));
		}
		let intent = self.journal.intent(&key, "CompleteMultipartUpload").await?;
		let completed = checksum_native::complete(
			c.complete_multipart_upload()
				.bucket(bucket)
				.key(&key)
				.upload_id(upload)
				.multipart_upload(manifest),
			Some(&actual),
		)
		.send()
		.await
		.map_err(|e| Error::native(e.code()))?;
		self.journal.result(intent, completed.version_id(), Some(upload), true).await?;
		if self.get(&key, None).await?.0 != bytes {
			return Err(Error::local("ChecksumCompleteBytesMismatch"));
		}
		Ok(())
	}
}
