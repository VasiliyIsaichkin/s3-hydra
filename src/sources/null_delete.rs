use super::{Error, Result, probe::Probe};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{Delete, ObjectIdentifier},
};

impl Probe<'_> {
	/// Current bucket must already be suspended. This never changes settings.
	pub async fn null_version_delete(&mut self) -> Result<()> {
		let key = self.key().await?;
		let checked = async {
			self.put(&key, b"null-version-control".to_vec(), None, false).await?;
			let c = &self.native.client;
			let bucket = &self.native.descriptor.bucket;
			let intent = self.journal.intent(&key, "CreateNullMarker").await?;
			let marker = c.delete_object().bucket(bucket).key(&key).send().await;
			self.journal.result(intent, Some("null"), None, marker.is_ok()).await?;
			marker.map_err(|e| Error::native(e.code()))?;
			let markers = c
				.list_object_versions()
				.bucket(bucket)
				.prefix(&key)
				.send()
				.await
				.map_err(|e| Error::native(e.code()))?;
			if !markers
				.delete_markers()
				.iter()
				.any(|m| m.key() == Some(key.as_str()) && m.version_id() == Some("null"))
			{
				return Ok(false);
			}
			for (selector, absent) in [(uuid::Uuid::new_v4().to_string(), false), ("null".to_owned(), true)] {
				let intent = self.journal.intent(&key, "DeleteObjectsNullVersion").await?;
				let response = c
					.delete_objects()
					.bucket(bucket)
					.delete(
						Delete::builder()
							.objects(
								ObjectIdentifier::builder()
									.key(&key)
									.version_id(&selector)
									.build()
									.map_err(|_| Error::local("ProbeShape"))?,
							)
							.build()
							.map_err(|_| Error::local("ProbeShape"))?,
					)
					.send()
					.await;
				let success = response.as_ref().is_ok_and(|r| r.errors().is_empty());
				self.journal.result(intent, Some(&selector), None, success).await?;
				let response = response.map_err(|e| Error::native(e.code()))?;
				if !response.errors().is_empty() {
					return Err(Error::native(response.errors()[0].code()));
				}
				let list = c
					.list_object_versions()
					.bucket(bucket)
					.prefix(&key)
					.send()
					.await
					.map_err(|e| Error::native(e.code()))?;
				let present =
					list.versions().iter().any(|v| v.key() == Some(key.as_str())) || list.delete_markers().iter().any(|v| v.key() == Some(key.as_str()));
				if present == absent {
					return Ok(false);
				}
			}
			Ok(true)
		}
		.await;
		let state = match &checked {
			Ok(true) => "supported",
			Ok(false) => "unsupported",
			Err(e) => e.state,
		};
		self.record(
			"DeleteObjects",
			"null_version_delete",
			state,
			"functional_positive_negative",
			"Exact owned null marker removed through standard DeleteObjects; wrong UUID leaves it intact; no configuration mutation",
		)
		.await?;
		match checked {
			Ok(true) => Ok(()),
			Ok(false) => Err(Error::local("NullVersionDeleteUnproven")),
			Err(e) => Err(e),
		}
	}
}
