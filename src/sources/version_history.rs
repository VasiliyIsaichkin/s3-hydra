use super::{Error, Result, probe::Probe};
use aws_sdk_s3::error::ProvideErrorMetadata;

impl Probe<'_> {
	pub async fn history(&mut self) -> Result<()> {
		let mode = self
			.native
			.client
			.get_bucket_versioning()
			.bucket(&self.native.descriptor.bucket)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		if mode.status().is_some_and(|s| s.as_str() == "Suspended") {
			return self.null_version_delete().await;
		}
		if mode.status().is_none_or(|s| s.as_str() != "Enabled") {
			return Ok(());
		}
		let key = self.key().await?;
		let checked = Box::pin(self.history_controls(&key)).await;
		let state = match &checked {
			Ok(true) => "supported",
			Ok(false) => "unsupported",
			Err(error) => error.state,
		};
		self.record(
			"Versioning",
			"history",
			state,
			"functional_positive_negative",
			"Own two versions: distinct non-null IDs, exact historical GET/HEAD, current bytes, LIST and unknown-version rejection; settings unchanged",
		)
		.await?;
		if checked.is_ok_and(|v| v) {
			let deletion = Box::pin(self.history_deletes(&key)).await;
			let state = match &deletion {
				Ok(true) => "supported",
				Ok(false) => "unsupported",
				Err(e) => e.state,
			};
			self.record(
				"Versioning",
				"exact_delete",
				state,
				"functional_positive_negative",
				"Exact old version and marker deletion; another version survives; unknown selector rejected in history control",
			)
			.await?;
		}
		Ok(())
	}

	async fn history_controls(&self, key: &str) -> Result<bool> {
		let first = b"history-first".to_vec();
		let second = b"history-second".to_vec();
		let a = self.put(key, first.clone(), None, false).await?;
		let b = self.put(key, second.clone(), None, false).await?;
		let (Some(a), Some(b)) = (a, b) else {
			return Ok(false);
		};
		if a.is_empty() || b.is_empty() || a == "null" || b == "null" || a == b {
			return Ok(false);
		}
		let c = &self.native.client;
		let bucket = &self.native.descriptor.bucket;
		let head = c
			.head_object()
			.bucket(bucket)
			.key(key)
			.version_id(&a)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		let old = c
			.get_object()
			.bucket(bucket)
			.key(key)
			.version_id(&a)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		let exact = old.version_id() == Some(a.as_str()) && head.version_id() == Some(a.as_str()) && head.content_length() == Some(first.len() as i64);
		let bytes = old.body.collect().await.map_err(|_| Error::local("BodyIndeterminate"))?.into_bytes();
		let current = self.get(key, None).await?.0;
		let list = c
			.list_object_versions()
			.bucket(bucket)
			.prefix(key)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		let contains = |id: &str| list.versions().iter().any(|v| v.key() == Some(key) && v.version_id() == Some(id));
		let absent = c.get_object().bucket(bucket).key(key).version_id(uuid::Uuid::new_v4().to_string()).send().await;
		let rejected = match absent {
			Err(error) if error.code() == Some("NoSuchVersion") => true,
			Err(error) => return Err(Error::native(error.code())),
			Ok(_) => false,
		};
		Ok(exact && bytes.as_ref() == first && current == second && contains(&a) && contains(&b) && rejected)
	}

	async fn history_deletes(&self, key: &str) -> Result<bool> {
		let c = &self.native.client;
		let bucket = &self.native.descriptor.bucket;
		let versions = c
			.list_object_versions()
			.bucket(bucket)
			.prefix(key)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		let old = versions
			.versions()
			.iter()
			.find(|v| v.key() == Some(key) && v.is_latest() == Some(false))
			.and_then(|v| v.version_id())
			.ok_or_else(|| Error::local("MissingHistoryControl"))?;
		let current = self.get(key, None).await?.0;
		let intent = self.journal.intent(key, "DeleteHistoryVersion").await?;
		let deleted = c.delete_object().bucket(bucket).key(key).version_id(old).send().await;
		self.journal.result(intent, Some(old), None, deleted.is_ok()).await?;
		deleted.map_err(|e| Error::native(e.code()))?;
		let missing = c.get_object().bucket(bucket).key(key).version_id(old).send().await;
		if !missing.is_err_and(|e| e.code() == Some("NoSuchVersion")) || self.get(key, None).await?.0 != current {
			return Ok(false);
		}
		let intent = self.journal.intent(key, "CreateHistoryMarker").await?;
		let marker = c.delete_object().bucket(bucket).key(key).send().await;
		self.journal
			.result(intent, marker.as_ref().ok().and_then(|v| v.version_id()), None, marker.is_ok())
			.await?;
		let marker = marker.map_err(|e| Error::native(e.code()))?;
		let id = marker
			.version_id()
			.filter(|v| !v.is_empty() && *v != "null")
			.ok_or_else(|| Error::local("MissingNativeMarkerId"))?;
		let read_marker = c.get_object().bucket(bucket).key(key).version_id(id).send().await;
		if !read_marker.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 405)) {
			return Ok(false);
		}
		let intent = self.journal.intent(key, "DeleteHistoryMarker").await?;
		let removed = c.delete_object().bucket(bucket).key(key).version_id(id).send().await;
		self.journal.result(intent, Some(id), None, removed.is_ok()).await?;
		removed.map_err(|e| Error::native(e.code()))?;
		let remaining = c
			.list_object_versions()
			.bucket(bucket)
			.prefix(key)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		Ok(remaining.versions().len() == 1 && remaining.delete_markers().is_empty() && self.get(key, None).await?.0 == current)
	}
}
