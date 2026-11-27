use super::{Error, Result, probe::Probe};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	primitives::ByteStream,
	types::{CompletedMultipartUpload, CompletedPart},
};
pub fn copy_condition_state(negative_code: Option<&str>, negative_succeeded: bool, intact: bool) -> &'static str {
	if negative_succeeded || !intact {
		return "unsupported";
	}
	if negative_code == Some("PreconditionFailed") {
		"supported"
	} else {
		Error::native(negative_code).state
	}
}
impl Probe<'_> {
	pub async fn staging_preservation(&mut self) -> Result<()> {
		let key = self.key().await?;
		let bytes = b"staging-preservation-control".to_vec();
		self.put(&key, bytes.clone(), None, false).await?;
		let upload = self.upload(&key).await?;
		let before = match self.get(&key, None).await {
			Ok((data, _)) => data == bytes,
			Err(e) if e.code == "NoSuchKey" => false,
			Err(e) => return Err(e),
		};
		let intent = self.journal.intent(&key, "AbortMultipartUploadPreservation").await?;
		let aborted = self
			.native
			.client
			.abort_multipart_upload()
			.bucket(&self.native.descriptor.bucket)
			.key(&key)
			.upload_id(&upload)
			.send()
			.await;
		self.journal.result(intent, None, Some(&upload), aborted.is_ok()).await?;
		aborted.map_err(|e| Error::native(e.code()))?;
		let after = match self.get(&key, None).await {
			Ok((data, _)) => data == bytes,
			Err(e) if e.code == "NoSuchKey" => false,
			Err(e) => return Err(e),
		};
		self.record(
			"Multipart",
			"staging_preserves_current",
			if before && after { "supported" } else { "unsupported" },
			"functional_positive_negative",
			"Existing own object survives Create/Abort; staged data must not replace current bytes",
		)
		.await
	}
	pub(super) async fn upload(&self, key: &str) -> Result<String> {
		let id = self.journal.intent(key, "CreateMultipartUpload").await?;
		match self
			.native
			.client
			.create_multipart_upload()
			.bucket(&self.native.descriptor.bucket)
			.key(key)
			.send()
			.await
		{
			Ok(v) => {
				self.journal.result(id, None, v.upload_id(), true).await?;
				v.upload_id.ok_or(Error::local("MissingUploadId"))
			}
			Err(e) => {
				self.journal.result(id, None, None, false).await?;
				Err(Error::native(e.code()))
			}
		}
	}
	pub(super) async fn part(&self, key: &str, upload: &str, n: i32, data: Vec<u8>) -> Result<CompletedPart> {
		let id = self.journal.intent(key, "UploadPart").await?;
		let v = self
			.native
			.client
			.upload_part()
			.bucket(&self.native.descriptor.bucket)
			.key(key)
			.upload_id(upload)
			.part_number(n)
			.body(ByteStream::from(data))
			.send()
			.await;
		self.journal.result(id, None, Some(upload), v.is_ok()).await?;
		let v = v.map_err(|e| Error::native(e.code()))?;
		Ok(CompletedPart::builder().part_number(n).set_e_tag(v.e_tag).build())
	}
	pub async fn multipart(&mut self, _source: &str) -> Result<()> {
		let key = self.key().await?;
		let base = b"existing-destination".to_vec();
		self.put(&key, base.clone(), None, false).await?;
		let head = self
			.native
			.client
			.head_object()
			.bucket(&self.native.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		let etag = head.e_tag().ok_or(Error::local("MissingEtag"))?;
		let upload = self.upload(&key).await?;
		let a = vec![31; 5 * 1024 * 1024];
		let b = vec![47; 1024 * 1024];
		let (pa, pb) = tokio::try_join!(self.part(&key, &upload, 1, a.clone()), self.part(&key, &upload, 2, b.clone()))?;
		let parts = self
			.native
			.client
			.list_parts()
			.bucket(&self.native.descriptor.bucket)
			.key(&key)
			.upload_id(&upload)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		if parts.parts().len() != 2 {
			return Err(Error::local("ListPartsMismatch"));
		}
		let completed = CompletedMultipartUpload::builder().parts(pa).parts(pb).build();
		// Same-form negative and matching positive If-Match on an existing destination.
		let id = self.journal.intent(&key, "CompleteMultipartUploadIfMatchNegative").await?;
		let neg = self
			.native
			.client
			.complete_multipart_upload()
			.bucket(&self.native.descriptor.bucket)
			.key(&key)
			.upload_id(&upload)
			.multipart_upload(completed.clone())
			.if_match("\"never-matches\"")
			.send()
			.await;
		self.journal
			.result(id, neg.as_ref().ok().and_then(|v| v.version_id()), Some(&upload), neg.is_ok())
			.await?;
		let neg_rejected = neg.as_ref().is_err_and(|e| e.code() == Some("PreconditionFailed"));
		if let Err(e) = &neg
			&& !matches!(
				e.code(),
				Some("PreconditionFailed" | "NoSuchKey" | "NotImplemented" | "UnsupportedOperation" | "InvalidRequest")
			) {
			return Err(Error::native(e.code()));
		}
		if neg.is_err() {
			if self.get(&key, None).await?.0 != base {
				return Err(Error::local("CompleteNegativeChangedBytes"));
			}
			let id = self.journal.intent(&key, "CompleteMultipartUpload").await?;
			let done = self
				.native
				.client
				.complete_multipart_upload()
				.bucket(&self.native.descriptor.bucket)
				.key(&key)
				.upload_id(&upload)
				.multipart_upload(completed)
				.if_match(etag)
				.send()
				.await;
			self.journal
				.result(id, done.as_ref().ok().and_then(|v| v.version_id()), Some(&upload), done.is_ok())
				.await?;
			done.map_err(|e| Error::native(e.code()))?;
		}
		let bytes = self.get(&key, None).await?.0;
		if bytes.len() != a.len() + b.len() || bytes[..a.len()] != a || bytes[a.len()..] != b {
			return Err(Error::local("MultipartBytesMismatch"));
		}
		self.record(
			"CompleteMultipartUpload",
			"if_match",
			if neg_rejected { "supported" } else { "unsupported" },
			"functional_positive_negative",
			"matching positive and mismatching negative If-Match; unchanged destination after rejection; 6 MiB exact completion; no revision fencing",
		)
		.await?;
		let abort_key = self.key().await?;
		let abort_id = self.upload(&abort_key).await?;
		let intent = self.journal.intent(&abort_key, "UploadPartCopy").await?;
		let copied = self
			.native
			.client
			.upload_part_copy()
			.bucket(&self.native.descriptor.bucket)
			.key(&abort_key)
			.upload_id(&abort_id)
			.part_number(1)
			.copy_source(format!("{}/{}", self.native.descriptor.bucket, key))
			.send()
			.await;
		self.journal.result(intent, None, Some(&abort_id), copied.is_ok()).await?;
		if let Err(ref error) = copied {
			let raw = error.raw_response();
			let body = raw.and_then(|r| r.body().bytes());
			let xml_tags = body.and_then(|b| std::str::from_utf8(b).ok()).map(|text| {
				text.split('<')
					.skip(1)
					.filter_map(|part| {
						let tag = part.split(['>', ' ', '/', '?']).next()?;
						(!tag.is_empty() && tag.len() < 64 && tag.bytes().all(|c| c.is_ascii_alphanumeric() || c == b':')).then(|| tag.to_owned())
					})
					.take(32)
					.collect::<Vec<_>>()
			});
			self.evidence.push(serde_json::json!({"operation":"UploadPartCopy","diagnostic":{
				"status":raw.map(|r|r.status().as_u16()),
				"nativeErrorCode":error.code().map(|code|Error::native(Some(code)).code),
				"requestId":raw.and_then(|r|r.headers().get("x-amz-request-id")),
				"bodyBytes":body.map(|b|b.len()),"xmlTags":xml_tags,
				"responseDeserializationFailed":matches!(error,aws_sdk_s3::error::SdkError::ResponseError(_))
			}}));
		}
		self.record(
			"UploadPartCopy",
			"basic",
			copied.as_ref().map_or_else(|error| Error::native(error.code()).state, |_| "supported"),
			"functional_positive",
			"own completed MPU object as copy source",
		)
		.await?;
		let intent = self.journal.intent(&abort_key, "AbortMultipartUpload").await?;
		let abort = self
			.native
			.client
			.abort_multipart_upload()
			.bucket(&self.native.descriptor.bucket)
			.key(&abort_key)
			.upload_id(&abort_id)
			.send()
			.await;
		self.journal.result(intent, None, Some(&abort_id), abort.is_ok()).await?;
		abort.map_err(|e| Error::native(e.code()))?;
		self.record(
			"Multipart",
			"parallel_parts_list_complete_abort",
			"supported",
			"functional_positive",
			"5 MiB plus 1 MiB exact data",
		)
		.await
	}
	pub async fn copy(&mut self, source: &str) -> Result<()> {
		let key = self.key().await?;
		let head = self
			.native
			.client
			.head_object()
			.bucket(&self.native.descriptor.bucket)
			.key(source)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		let mut state = "unknown";
		for (condition, negative) in [(head.e_tag().unwrap_or(""), false), ("\"never-matches\"", true)] {
			let intent = self.journal.intent(&key, "CopyObject").await?;
			let r = self
				.native
				.client
				.copy_object()
				.bucket(&self.native.descriptor.bucket)
				.key(&key)
				.copy_source(format!("{}/{}", self.native.descriptor.bucket, source))
				.copy_source_if_match(condition)
				.send()
				.await;
			self.journal
				.result(intent, r.as_ref().ok().and_then(|v| v.version_id()), None, r.is_ok())
				.await?;
			if !negative {
				if let Err(error) = r {
					self.record(
						"CopyObject",
						"source_if_match",
						Error::native(error.code()).state,
						"functional_positive",
						"positive control failed; no negative semantic conclusion",
					)
					.await?;
					return Ok(());
				}
			} else {
				state = copy_condition_state(r.as_ref().err().and_then(|e| e.code()), r.is_ok(), true);
			}
		}
		if self.get(&key, None).await?.0 != self.get(source, None).await?.0 {
			return Err(Error::local("CopyMismatch"));
		}
		self.record(
			"CopyObject",
			"source_if_match",
			state,
			"functional_positive_negative",
			"positive/negative source condition; exact bytes",
		)
		.await?;
		self.record(
			"CopyObject",
			"destination_fencing",
			"unknown",
			"untested",
			"not established by source conditions; no physical revision fencing",
		)
		.await
	}
}
