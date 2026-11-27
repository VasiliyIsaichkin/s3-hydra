use super::{Error, Native, Result, journal::Journal};
use aws_sdk_s3::operation::RequestId;
use aws_sdk_s3::{error::ProvideErrorMetadata, primitives::ByteStream};
use base64::Engine;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
pub struct Probe<'a> {
	pub native: &'a Native,
	pub journal: &'a Journal,
	pub evidence: Vec<Value>,
}
pub fn lock_configuration_safe(config: Option<&aws_sdk_s3::types::ObjectLockConfiguration>) -> bool {
	config.is_some_and(|c| c.rule().is_none())
}
pub fn unsatisfiable_range_status(status: Option<u16>) -> bool {
	status == Some(416)
}
impl Probe<'_> {
	pub async fn key(&self) -> Result<String> {
		let key = uuid::Uuid::new_v4().to_string();
		let c = &self.native.client;
		let b = &self.native.descriptor.bucket;
		match c.head_object().bucket(b).key(&key).send().await {
			Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 404) => {}
			_ => return Err(Error::local("ProbeKeyAbsenceUnproven")),
		}
		let v = c
			.list_object_versions()
			.bucket(b)
			.prefix(&key)
			.max_keys(1)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		let u = c
			.list_multipart_uploads()
			.bucket(b)
			.prefix(&key)
			.max_uploads(1)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		if !v.versions().is_empty() || !v.delete_markers().is_empty() || !u.uploads().is_empty() {
			return Err(Error::local("ProbeKeyCollision"));
		}
		self.journal.register(&key).await?;
		Ok(key)
	}
	pub async fn safety(&mut self) -> Result<()> {
		let c = &self.native.client;
		let b = &self.native.descriptor.bucket;
		c.head_bucket().bucket(b).send().await.map_err(|e| Error::native(e.code()))?;
		let v = self.read_versioning().await?;
		let enabled = v.status().is_some_and(|s| s.as_str() == "Enabled");
		self.journal
			.evidence(
				"GetBucketVersioning",
				if enabled { "versioning_enabled" } else { "versioning_disabled" },
				"supported",
				"configuration_read",
				"Режим прочитан стандартным API; настройки не менялись",
			)
			.await?;
		let lock = c.get_object_lock_configuration().bucket(b).send().await;
		match lock {
			Ok(x) if lock_configuration_safe(x.object_lock_configuration()) => {}
			Err(ref e) if matches!(e.code(), Some("ObjectLockConfigurationNotFoundError" | "NoSuchObjectLockConfiguration")) => {}
			Err(e) => return Err(Error::native(e.code())),
			_ => return Err(Error::local("ProtectionUnknownOrRetention")),
		}
		// Exact-version and MPU discovery must be possible before the first write.
		c.list_object_versions()
			.bucket(b)
			.prefix(uuid::Uuid::new_v4().to_string())
			.max_keys(1)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		c.list_multipart_uploads()
			.bucket(b)
			.prefix(uuid::Uuid::new_v4().to_string())
			.max_uploads(1)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		self.evidence
			.push(json!({"operation":"Safety","versioning":v.status().map(|s|s.as_str()),"defaultRetention":"absent","state":"supported"}));
		Ok(())
	}
	pub async fn read_versioning(&self) -> Result<aws_sdk_s3::operation::get_bucket_versioning::GetBucketVersioningOutput> {
		let result = self
			.native
			.client
			.get_bucket_versioning()
			.bucket(&self.native.descriptor.bucket)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		let feature = match result.status().map(|s| s.as_str()) {
			None => "native_never_enabled",
			Some("Enabled") => "native_enabled",
			Some("Suspended") => "native_suspended",
			_ => return Err(Error::local("UnknownVersioningMode")),
		};
		self.journal
			.evidence(
				"GetBucketVersioning",
				feature,
				"supported",
				"configuration_read",
				"Actual standard API state; no settings changed",
			)
			.await?;
		Ok(result)
	}
	pub async fn put(&self, key: &str, body: Vec<u8>, condition: Option<&str>, bad_checksum: bool) -> Result<Option<String>> {
		self.put_observed(key, body, condition, bad_checksum, super::observation::Observation::default())
			.await
	}
	async fn put_observed(
		&self,
		key: &str,
		body: Vec<u8>,
		condition: Option<&str>,
		bad_checksum: bool,
		observation: super::observation::Observation,
	) -> Result<Option<String>> {
		let intent = self.journal.intent(key, "PutObject").await?;
		let mut r = self
			.native
			.client
			.put_object()
			.bucket(&self.native.descriptor.bucket)
			.key(key)
			.metadata("user-note", "p04")
			.body(ByteStream::from(body));
		if let Some(etag) = condition {
			r = r.if_match(etag);
		}
		if bad_checksum {
			r = r.checksum_sha256("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
		}
		match r.customize().interceptor(observation).send().await {
			Ok(v) => {
				self.journal.result(intent, v.version_id(), None, true).await?;
				Ok(v.version_id)
			}
			Err(e) => {
				self.journal.result(intent, None, None, false).await?;
				Err(Error::native(e.code()))
			}
		}
	}
	pub async fn get(&self, key: &str, range: Option<&str>) -> Result<(Vec<u8>, Option<String>)> {
		let r = self
			.native
			.client
			.get_object()
			.bucket(&self.native.descriptor.bucket)
			.key(key)
			.set_range(range.map(str::to_owned))
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		let content_range = r.content_range;
		let bytes = r.body.collect().await.map_err(|_| Error::local("BodyIndeterminate"))?.into_bytes().to_vec();
		Ok((bytes, content_range))
	}
	pub async fn record(&mut self, operation: &str, feature: &str, state: &str, level: &str, reason: &str) -> Result<()> {
		self.journal.evidence(operation, feature, state, level, reason).await?;
		self.evidence
			.push(json!({"operation":operation,"feature":feature,"state":state,"evidenceLevel":level,"reason":reason}));
		Ok(())
	}
	pub async fn matrix(&mut self) -> Result<()> {
		self.safety().await?;
		self.read_native_policies().await?;
		self.io_matrix().await?;
		for algorithm in crate::objects::checksum::Algorithm::ALL {
			for kind in ["FULL_OBJECT", "COMPOSITE"] {
				let Ok(contract) = crate::objects::checksum::Contract::parse(algorithm.name(), Some(kind)) else {
					continue;
				};
				// Optional capabilities can remain unknown/forbidden. They are never
				// promoted by the success of unrelated basic I/O; cleanup is still
				// mandatory for every registered probe. Journal failure is fatal.
				if let Err(error) = self.multipart_checksum(&contract).await
					&& error.code == "JournalUnavailable"
				{
					return Err(error);
				}
			}
		}
		Ok(())
	}
	pub async fn io_matrix(&mut self) -> Result<()> {
		let key = self.key().await?;
		let bytes = b"p04-independent-sha256-and-range".to_vec();
		self.put(&key, bytes.clone(), None, false).await?;
		let head = self
			.native
			.client
			.head_object()
			.bucket(&self.native.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		if head.content_length() != Some(bytes.len() as i64) || head.metadata().and_then(|m| m.get("user-note")).map(String::as_str) != Some("p04") {
			return Err(Error::local("HeadMismatch"));
		}
		let actual = self.get(&key, None).await?.0;
		self.evidence
			.push(json!({"operation":"HeadObject","requestId":head.request_id(),"nativeVersionId":head.version_id(),"bytes":head.content_length()}));
		if Sha256::digest(&actual) != Sha256::digest(&bytes) {
			return Err(Error::local("DigestMismatch"));
		}
		self.record(
			"PutGetHead",
			"basic",
			"supported",
			"functional_positive",
			&format!(
				"bytes={};sha256={};user_metadata=exact",
				bytes.len(),
				Sha256::digest(&bytes).iter().map(|b| format!("{b:02x}")).collect::<String>()
			),
		)
		.await?;
		for (range, start, end) in [
			("bytes=2-6", 2, 6),
			("bytes=7-", 7, bytes.len() - 1),
			("bytes=-4", bytes.len() - 4, bytes.len() - 1),
		] {
			let (data, content) = self.get(&key, Some(range)).await?;
			if data != bytes[start..=end] || content != Some(format!("bytes {start}-{end}/{}", bytes.len())) {
				return Err(Error::local("RangeMismatch"));
			}
		}
		let unsatisfiable = self
			.native
			.client
			.get_object()
			.bucket(&self.native.descriptor.bucket)
			.key(&key)
			.range("bytes=9999-")
			.send()
			.await;
		if let Err(ref e) = unsatisfiable {
			let raw = e.raw_response();
			self.evidence.push(json!({"operation":"GetObject","form":"bytes=9999-","diagnostic":{
			"status":raw.map(|r|r.status().as_u16()),"nativeErrorCode":e.code().map(|code|Error::native(Some(code)).code),
				"contentType":raw.and_then(|r|r.headers().get("content-type")),
				"contentLength":raw.and_then(|r|r.headers().get("content-length")),
				"contentRange":raw.and_then(|r|r.headers().get("content-range")),
				"requestId":raw.and_then(|r|r.headers().get("x-amz-request-id")),
				"bodyBytes":raw.and_then(|r|r.body().bytes()).map(|b|b.len())
			}}));
		}
		match unsatisfiable {
			Err(e) if unsatisfiable_range_status(e.raw_response().map(|r| r.status().as_u16())) => {}
			_ => return Err(Error::local("Range416Missing")),
		}
		self.record(
			"GetObject",
			"range_closed_open_suffix_416",
			"supported",
			"functional_positive_negative",
			"exact bytes and Content-Range",
		)
		.await?;
		let etag = head.e_tag().ok_or(Error::local("MissingEtag"))?;
		let positive_observation = super::observation::Observation::default();
		let negative_observation = super::observation::Observation::default();
		let positive = self.put_observed(&key, bytes.clone(), Some(etag), false, positive_observation.clone()).await;
		let negative = self
			.put_observed(&key, b"must-not-write".to_vec(), Some("\"never-matches\""), false, negative_observation.clone())
			.await;
		let intact = self.get(&key, None).await?.0 == bytes;
		self.evidence.push(json!({"operation":"PutObject","feature":"if_match_controls","positive":{"response":positive_observation.snapshot(),"sdkSuccess":positive.is_ok(),"code":positive.as_ref().err().map(|e|&e.code)},"negative":{"response":negative_observation.snapshot(),"sdkSuccess":negative.is_ok(),"code":negative.as_ref().err().map(|e|&e.code)},"readbackIntact":intact}));
		let state = if positive.is_ok() && negative.as_ref().is_err_and(|e| e.code == "PreconditionFailed") && intact {
			"supported"
		} else if negative.is_ok() || !intact {
			"unsupported"
		} else {
			"unknown"
		};
		self.record(
			"PutObject",
			"if_match",
			state,
			"functional_positive_negative",
			"positive and negative control; readback; ETag is not revision fencing",
		)
		.await?;
		self.put(&key, bytes.clone(), None, false).await?;
		let checksum = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(&bytes));
		let intent = self.journal.intent(&key, "PutObjectValidChecksum").await?;
		let valid = self
			.native
			.client
			.put_object()
			.bucket(&self.native.descriptor.bucket)
			.key(&key)
			.checksum_sha256(checksum)
			.body(ByteStream::from(bytes.clone()))
			.send()
			.await;
		self.journal
			.result(intent, valid.as_ref().ok().and_then(|v| v.version_id()), None, valid.is_ok())
			.await?;
		let bad = self.put(&key, b"bad-checksum".to_vec(), None, true).await;
		let intact = match self.get(&key, None).await {
			Ok((data, _)) => data == bytes,
			Err(e) if e.code == "NoSuchKey" => false,
			Err(e) => return Err(e),
		};
		self.record(
			"PutObject",
			"checksum_sha256_header",
			if valid.is_ok() && bad.as_ref().is_err_and(|e| matches!(e.code.as_str(), "BadDigest" | "InvalidDigest")) && intact {
				"supported"
			} else if bad.is_ok() || !intact {
				"unsupported"
			} else {
				"unknown"
			},
			"functional_positive_negative",
			"corrupted explicit SHA256 header, fixed Bytes body; not streaming trailers",
		)
		.await?;
		self.put(&key, bytes.clone(), None, false).await?;
		self.multipart(&key).await?;
		self.complete_if_none_match().await?;
		self.staging_preservation().await?;
		self.copy(&key).await?;
		Box::pin(self.put_if_none_match()).await?;
		Box::pin(self.history()).await?;
		self.delete_basic().await?;
		Ok(())
	}
}
