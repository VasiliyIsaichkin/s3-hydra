use super::{Error, Result, probe::Probe};
use aws_sdk_s3::error::ProvideErrorMetadata;
impl Probe<'_> {
	pub async fn cleanup(&mut self) -> Result<()> {
		let c = self.journal.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
		let row = c.query_one("SELECT temporary_keys FROM probe_run WHERE id=$1", &[&self.journal.run]).await?;
		let keys: Vec<Vec<u8>> = row.get(0);
		drop(c);
		for raw in keys {
			let key = String::from_utf8(raw).map_err(|_| Error::local("InvalidOwnedKey"))?;
			// Prefix API is only discovery. Exact equality is mandatory before any deletion.
			for _ in 0..32 {
				let uploads = self
					.native
					.client
					.list_multipart_uploads()
					.bucket(&self.native.descriptor.bucket)
					.prefix(&key)
					.max_uploads(1000)
					.send()
					.await
					.map_err(|e| Error::local(&format!("CleanupStep1:{}", Error::native(e.code()).code)))?;
				if uploads.is_truncated() == Some(true) {
					return Err(Error::local("CleanupDiscoveryBudget"));
				}
				for upload in uploads.uploads().iter().filter(|u| u.key() == Some(key.as_str())) {
					let uid = upload.upload_id().ok_or(Error::local("MissingUploadId"))?;
					let intent = self.journal.intent(&key, "CleanupAbort").await?;
					self.journal.result(intent, None, Some(uid), false).await?;
					self.native
						.client
						.abort_multipart_upload()
						.bucket(&self.native.descriptor.bucket)
						.key(&key)
						.upload_id(uid)
						.send()
						.await
						.map_err(|e| Error::local(&format!("CleanupStep2:{}", Error::native(e.code()).code)))?;
					self.journal.result(intent, None, Some(uid), true).await?;
				}
				let versions = self
					.native
					.client
					.list_object_versions()
					.bucket(&self.native.descriptor.bucket)
					.prefix(&key)
					.max_keys(1000)
					.send()
					.await
					.map_err(|e| Error::local(&format!("CleanupStep3:{}", Error::native(e.code()).code)))?;
				if versions.is_truncated() == Some(true) {
					return Err(Error::local("CleanupDiscoveryBudget"));
				}
				let ids: Vec<_> = versions
					.versions()
					.iter()
					.filter(|v| v.key() == Some(key.as_str()))
					.filter_map(|v| v.version_id())
					.chain(
						versions
							.delete_markers()
							.iter()
							.filter(|v| v.key() == Some(key.as_str()))
							.filter_map(|v| v.version_id()),
					)
					.collect();
				for version in &ids {
					let intent = self.journal.intent(&key, "CleanupDeleteVersion").await?;
					self.journal.result(intent, Some(version), None, false).await?;
					if *version == "null"
						&& versions
							.delete_markers()
							.iter()
							.any(|m| m.key() == Some(key.as_str()) && m.version_id() == Some("null"))
					{
						let result = self
							.native
							.client
							.delete_objects()
							.bucket(&self.native.descriptor.bucket)
							.delete(
								aws_sdk_s3::types::Delete::builder()
									.objects(
										aws_sdk_s3::types::ObjectIdentifier::builder()
											.key(&key)
											.version_id("null")
											.build()
											.map_err(|_| Error::local("CleanupShape"))?,
									)
									.build()
									.map_err(|_| Error::local("CleanupShape"))?,
							)
							.send()
							.await
							.map_err(|e| Error::native(e.code()))?;
						if !result.errors().is_empty() {
							return Err(Error::native(result.errors()[0].code()));
						}
						self.journal.result(intent, Some("null"), None, true).await?;
						continue;
					}
					self.native
						.client
						.delete_object()
						.bucket(&self.native.descriptor.bucket)
						.key(&key)
						.version_id(*version)
						.send()
						.await
						.map_err(|e| Error::local(&format!("CleanupStep4:{}", Error::native(e.code()).code)))?;
					self.journal.result(intent, Some(version), None, true).await?;
				}
				if ids.is_empty() && uploads.uploads().iter().all(|u| u.key() != Some(key.as_str())) {
					match self.native.client.head_object().bucket(&self.native.descriptor.bucket).key(&key).send().await {
						Err(e) if matches!(e.code(), Some("NotFound" | "NoSuchKey")) || e.raw_response().is_some_and(|r| r.status().as_u16() == 404) => {
							break;
						}
						Ok(_) => {
							let intent = self.journal.intent(&key, "CleanupDeleteObject").await?;
							let r = self.native.client.delete_object().bucket(&self.native.descriptor.bucket).key(&key).send().await;
							self.journal
								.result(intent, r.as_ref().ok().and_then(|v| v.version_id()), None, r.is_ok())
								.await?;
							r.map_err(|e| Error::local(&format!("CleanupStep5:{}", Error::native(e.code()).code)))?;
						}
						Err(e) => {
							return Err(Error::local(&format!("CleanupStep6:{}", Error::native(e.code()).code)));
						}
					}
				}
			}
			// Independent second absence check, not successful DELETE alone.
			let versions = self
				.native
				.client
				.list_object_versions()
				.bucket(&self.native.descriptor.bucket)
				.prefix(&key)
				.send()
				.await
				.map_err(|e| Error::local(&format!("CleanupStep7:{}", Error::native(e.code()).code)))?;
			let uploads = self
				.native
				.client
				.list_multipart_uploads()
				.bucket(&self.native.descriptor.bucket)
				.prefix(&key)
				.send()
				.await
				.map_err(|e| Error::local(&format!("CleanupStep8:{}", Error::native(e.code()).code)))?;
			if versions.is_truncated() == Some(true)
				|| uploads.is_truncated() == Some(true)
				|| versions.versions().iter().any(|v| v.key() == Some(&key))
				|| versions.delete_markers().iter().any(|v| v.key() == Some(&key))
				|| uploads.uploads().iter().any(|v| v.key() == Some(&key))
			{
				return Err(Error::local("CleanupResidue"));
			}
			match self.native.client.head_object().bucket(&self.native.descriptor.bucket).key(&key).send().await {
				Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 404) => {}
				_ => return Err(Error::local("CleanupHeadAbsenceUnproven")),
			}
		}
		self.journal
			.pool
			.get()
			.await
			.map_err(|_| Error::local("JournalUnavailable"))?
			.execute("UPDATE probe_intent SET state='resolved' WHERE run_id=$1", &[&self.journal.run])
			.await?;
		self.journal
			.pool
			.get()
			.await
			.map_err(|_| Error::local("JournalUnavailable"))?
			.execute("UPDATE probe_run SET cleanup_status='clean',state='finished' WHERE id=$1", &[&self.journal.run])
			.await?;
		self.record(
			"Cleanup",
			"exact_owned_versions_markers_uploads",
			"supported",
			"functional_positive_negative",
			"two absence checks; exact Key filter; foreign keys untouched",
		)
		.await
	}
}
