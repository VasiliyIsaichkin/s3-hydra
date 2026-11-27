use super::{Error, Result, probe::Probe};
use aws_sdk_s3::{error::ProvideErrorMetadata, types::CompletedMultipartUpload};

impl Probe<'_> {
	pub async fn complete_if_none_match(&mut self) -> Result<()> {
		let negative_key = self.key().await?;
		let original = b"original-condition-control".to_vec();
		let replacement = b"completed-condition-control".to_vec();
		self.put(&negative_key, original.clone(), None, false).await?;
		let negative_upload = self.upload(&negative_key).await?;
		let part = self.part(&negative_key, &negative_upload, 1, replacement.clone()).await?;
		let intent = self.journal.intent(&negative_key, "CompleteMultipartUploadIfNoneMatchNegative").await?;

		let negative = self
			.native
			.client
			.complete_multipart_upload()
			.bucket(&self.native.descriptor.bucket)
			.key(&negative_key)
			.upload_id(&negative_upload)
			.if_none_match("*")
			.multipart_upload(CompletedMultipartUpload::builder().parts(part).build())
			.send()
			.await;
		self.journal
			.result(
				intent,
				negative.as_ref().ok().and_then(|r| r.version_id()),
				Some(&negative_upload),
				negative.is_ok(),
			)
			.await?;
		let intact = self.get(&negative_key, None).await?.0 == original;

		let positive_key = self.key().await?;
		let positive_upload = self.upload(&positive_key).await?;
		let part = self.part(&positive_key, &positive_upload, 1, replacement.clone()).await?;
		let intent = self.journal.intent(&positive_key, "CompleteMultipartUploadIfNoneMatchPositive").await?;

		let positive = self
			.native
			.client
			.complete_multipart_upload()
			.bucket(&self.native.descriptor.bucket)
			.key(&positive_key)
			.upload_id(&positive_upload)
			.if_none_match("*")
			.multipart_upload(CompletedMultipartUpload::builder().parts(part).build())
			.send()
			.await;
		self.journal
			.result(
				intent,
				positive.as_ref().ok().and_then(|r| r.version_id()),
				Some(&positive_upload),
				positive.is_ok(),
			)
			.await?;
		let exact = if positive.is_ok() {
			self.get(&positive_key, None).await?.0 == replacement
		} else {
			false
		};
		let state = if negative.is_ok() || !intact || (positive.is_ok() && !exact) {
			"unsupported"
		} else if negative.as_ref().err().and_then(|e| e.code()) == Some("PreconditionFailed") && positive.is_ok() && exact {
			"supported"
		} else {
			Error::native(
				positive
					.as_ref()
					.err()
					.and_then(|e| e.code())
					.or_else(|| negative.as_ref().err().and_then(|e| e.code())),
			)
			.state
		};

		self.record(
			"CompleteMultipartUpload",
			"if_none_match",
			state,
			"functional_positive_negative",
			"Existing own object unchanged after rejection; absent own key completed with exact bytes; settings unchanged",
		)
		.await
	}
}
