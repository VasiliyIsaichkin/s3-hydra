use super::{Error, Native, Result, probe::Probe};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{BucketVersioningStatus, CorsConfiguration, CorsRule as NativeCorsRule, VersioningConfiguration},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
mod lifecycle;
mod lock;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Cors {
	rules: Vec<CorsRule>,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CorsRule {
	#[serde(skip_serializing_if = "Option::is_none")]
	id: Option<String>,
	allowed_origins: Vec<String>,
	allowed_methods: Vec<String>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	allowed_headers: Vec<String>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	expose_headers: Vec<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	max_age_seconds: Option<i32>,
}
pub fn read_operation(field: &str) -> &'static str {
	match field {
		"cors" => "GetBucketCors",
		"lifecycle" => "GetBucketLifecycleConfiguration",
		"objectLock" => "GetObjectLockConfiguration",
		"versioningMode" => "GetBucketVersioning",
		_ => "UnknownNativePolicy",
	}
}
pub fn write_operation(field: &str, value: &Value) -> &'static str {
	match field {
		"cors" if value["rules"].as_array().is_some_and(Vec::is_empty) => "DeleteBucketCors",
		"lifecycle" if value["rules"].as_array().is_some_and(Vec::is_empty) => "DeleteBucketLifecycle",
		"cors" => "PutBucketCors",
		"lifecycle" => "PutBucketLifecycleConfiguration",
		"objectLock" => "PutObjectLockConfiguration",
		"versioningMode" => "PutBucketVersioning",
		_ => "UnknownNativePolicy",
	}
}

fn invalid() -> Error {
	Error::local("InvalidNativePolicy")
}
fn strings(values: &mut [String], minimum: usize, maximum: usize, max_len: usize) -> Result<()> {
	if values.len() < minimum || values.len() > maximum || values.iter().any(|s| s.is_empty() || s.len() > max_len || s.contains(['\r', '\n', '\0'])) {
		return Err(invalid());
	}
	values.sort();
	if values.windows(2).any(|p| p[0] == p[1]) {
		return Err(invalid());
	}
	Ok(())
}
pub fn normalize(field: &str, value: &Value) -> Result<Value> {
	match field {
		"lifecycle" => lifecycle::normalize(value),
		"objectLock" => lock::normalize(value),
		"versioningMode" if matches!(value.as_str(), Some("enabled" | "disabled")) => Ok(value.clone()),
		"cors" => {
			let mut cors: Cors = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
			if cors.rules.len() > 100 {
				return Err(invalid());
			}
			let mut ids = std::collections::HashSet::new();
			for rule in &mut cors.rules {
				if let Some(id) = &rule.id
					&& (id.is_empty() || id.len() > 255 || !ids.insert(id.clone()))
				{
					return Err(invalid());
				}
				strings(&mut rule.allowed_origins, 1, 100, 2048)?;
				strings(&mut rule.allowed_methods, 1, 5, 10)?;
				strings(&mut rule.allowed_headers, 0, 100, 256)?;
				strings(&mut rule.expose_headers, 0, 100, 256)?;
				if rule
					.allowed_methods
					.iter()
					.any(|m| !["GET", "HEAD", "PUT", "POST", "DELETE"].contains(&m.as_str()))
					|| rule.max_age_seconds.is_some_and(|n| n < 0)
				{
					return Err(invalid());
				}
			}
			serde_json::to_value(cors).map_err(|_| invalid())
		}
		_ => Err(invalid()),
	}
}

pub async fn read(native: &Native, field: &str) -> Result<Value> {
	let c = &native.client;
	let bucket = &native.descriptor.bucket;
	match field {
		"lifecycle" => lifecycle::read(native).await,
		"objectLock" => lock::read(native).await,
		"versioningMode" => {
			let result = c
				.get_bucket_versioning()
				.bucket(bucket)
				.send()
				.await
				.map_err(|e| Error::request(&e, e.code()))?;
			Ok(json!(if result.status().is_some_and(|s| s.as_str() == "Enabled") {
				"enabled"
			} else {
				"disabled"
			}))
		}
		"cors" => {
			let response = c.get_bucket_cors().bucket(bucket).send().await;
			let rules = match response {
				Ok(v) => v.cors_rules.unwrap_or_default(),
				Err(e) if e.code() == Some("NoSuchCORSConfiguration") => Vec::new(),
				Err(e) => return Err(Error::request(&e, e.code())),
			};
			let cors = Cors {
				rules: rules
					.into_iter()
					.map(|r| CorsRule {
						id: r.id,
						allowed_origins: r.allowed_origins,
						allowed_methods: r.allowed_methods,
						allowed_headers: r.allowed_headers.unwrap_or_default(),
						expose_headers: r.expose_headers.unwrap_or_default(),
						max_age_seconds: r.max_age_seconds,
					})
					.collect(),
			};
			normalize(field, &serde_json::to_value(cors).map_err(|_| invalid())?)
		}
		_ => Err(Error::local("NativePolicyFieldUnverified")),
	}
}

pub async fn write(native: &Native, field: &str, value: &Value) -> Result<()> {
	let c = &native.client;
	let bucket = &native.descriptor.bucket;
	match field {
		"lifecycle" => return lifecycle::write(native, value).await,
		"objectLock" => return lock::write(native, value).await,
		"versioningMode" => {
			c.put_bucket_versioning()
				.bucket(bucket)
				.versioning_configuration(
					VersioningConfiguration::builder()
						.status(if value == "enabled" {
							BucketVersioningStatus::Enabled
						} else {
							BucketVersioningStatus::Suspended
						})
						.build(),
				)
				.send()
				.await
				.map_err(|e| Error::request(&e, e.code()))?;
		}
		"cors" => {
			let cors: Cors = serde_json::from_value(normalize(field, value)?).map_err(|_| invalid())?;
			if cors.rules.is_empty() {
				c.delete_bucket_cors().bucket(bucket).send().await.map_err(|e| Error::request(&e, e.code()))?;
			} else {
				let rules = cors
					.rules
					.into_iter()
					.map(|r| {
						NativeCorsRule::builder()
							.set_id(r.id)
							.set_allowed_origins(Some(r.allowed_origins))
							.set_allowed_methods(Some(r.allowed_methods))
							.set_allowed_headers((!r.allowed_headers.is_empty()).then_some(r.allowed_headers))
							.set_expose_headers((!r.expose_headers.is_empty()).then_some(r.expose_headers))
							.set_max_age_seconds(r.max_age_seconds)
							.build()
							.map_err(|_| invalid())
					})
					.collect::<Result<Vec<_>>>()?;
				c.put_bucket_cors()
					.bucket(bucket)
					.cors_configuration(CorsConfiguration::builder().set_cors_rules(Some(rules)).build().map_err(|_| invalid())?)
					.send()
					.await
					.map_err(|e| Error::request(&e, e.code()))?;
			}
		}
		_ => return Err(Error::local("NativePolicyFieldUnverified")),
	}
	Ok(())
}

pub fn protection_allows(current: &Value, desired: &Value) -> bool {
	lock::allows(current, desired)
}

impl Probe<'_> {
	pub async fn read_native_policies(&self) -> Result<()> {
		for field in ["versioningMode", "cors", "lifecycle", "objectLock"] {
			let result = read(self.native, field).await;
			self.journal
				.evidence(
					read_operation(field),
					"native_policy",
					result.as_ref().map_or_else(|e| e.state, |_| "supported"),
					"configuration_read",
					"Standard configuration read only; no write permission inferred",
				)
				.await?;
		}
		Ok(())
	}
}
