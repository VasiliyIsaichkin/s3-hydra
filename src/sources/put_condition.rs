use super::{Error, Result, probe::Probe};
use aws_sdk_s3::{error::ProvideErrorMetadata, primitives::ByteStream};

impl Probe<'_> {
	pub async fn put_if_none_match(&mut self) -> Result<()> {
		let key = self.key().await?;
		let bytes = b"put-if-none-positive".to_vec();
		let intent = self.journal.intent(&key, "PutIfNoneMatchPositive").await?;
		let positive = self
			.native
			.client
			.put_object()
			.bucket(&self.native.descriptor.bucket)
			.key(&key)
			.if_none_match("*")
			.body(ByteStream::from(bytes.clone()))
			.send()
			.await;
		self.journal
			.result(intent, positive.as_ref().ok().and_then(|v| v.version_id()), None, positive.is_ok())
			.await?;
		if let Err(error) = positive {
			return self
				.record(
					"PutObject",
					"if_none_match",
					Error::native(error.code()).state,
					"functional_positive_negative",
					"Positive control failed; no unsupported conclusion from transport/permissions",
				)
				.await;
		}
		let intent = self.journal.intent(&key, "PutIfNoneMatchNegative").await?;
		let negative = self
			.native
			.client
			.put_object()
			.bucket(&self.native.descriptor.bucket)
			.key(&key)
			.if_none_match("*")
			.body(ByteStream::from(b"must-not-replace".to_vec()))
			.send()
			.await;
		self.journal
			.result(intent, negative.as_ref().ok().and_then(|v| v.version_id()), None, negative.is_ok())
			.await?;
		let intact = self.get(&key, None).await?.0 == bytes;
		let state = if negative.as_ref().is_err_and(|e| e.code() == Some("PreconditionFailed")) && intact {
			"supported"
		} else if negative.is_ok() || !intact {
			"unsupported"
		} else {
			Error::native(negative.as_ref().err().and_then(|e| e.code())).state
		};
		self.record(
			"PutObject",
			"if_none_match",
			state,
			"functional_positive_negative",
			"Positive creation and negative existing Key; exact owned bytes preserved",
		)
		.await
	}
}
