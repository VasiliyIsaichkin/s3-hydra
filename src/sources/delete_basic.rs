use super::{Error, Result, probe::Probe};
use aws_sdk_s3::error::ProvideErrorMetadata;

impl Probe<'_> {
	pub async fn delete_basic(&mut self) -> Result<()> {
		let key = self.key().await?;
		self.put(&key, b"owned-delete-positive-control".to_vec(), None, false).await?;
		let intent = self.journal.intent(&key, "DeleteObject").await?;
		let result = self.native.client.delete_object().bucket(&self.native.descriptor.bucket).key(&key).send().await;
		self.journal
			.result(intent, result.as_ref().ok().and_then(|r| r.version_id()), None, result.is_ok())
			.await?;
		let checked = match result {
			Ok(_) => match self.native.client.head_object().bucket(&self.native.descriptor.bucket).key(&key).send().await {
				Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 404) => Ok(()),
				_ => Err(Error::local("DeleteAbsenceUnproven")),
			},
			Err(e) => Err(Error::native(e.code())),
		};
		self.record(
			"DeleteObject",
			"basic",
			checked.as_ref().map_or_else(|e| e.state, |_| "supported"),
			"functional_positive",
			"Successful ordinary DELETE of an owned existing object and current HEAD404; native versions cleaned separately",
		)
		.await?;
		checked
	}
}
