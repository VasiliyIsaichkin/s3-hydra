use super::{Error, Native, Result, invalid};
use aws_sdk_s3::{error::ProvideErrorMetadata, primitives::DateTime, types as s3};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Lifecycle {
	rules: Vec<Rule>,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Rule {
	id: String,
	enabled: bool,
	filter: Filter,
	#[serde(skip_serializing_if = "Option::is_none")]
	expiration: Option<Expiration>,
	#[serde(skip_serializing_if = "Option::is_none")]
	noncurrent_version_expiration: Option<Noncurrent>,
	#[serde(skip_serializing_if = "Option::is_none")]
	abort_incomplete_multipart_upload: Option<Abort>,
	#[serde(skip_serializing_if = "Option::is_none")]
	transitions: Option<Vec<Transition>>,
}
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Filter {
	#[serde(skip_serializing_if = "Option::is_none")]
	prefix: Option<String>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	tags: Vec<Tag>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Tag {
	key: String,
	value: String,
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Expiration {
	Days { days: i32 },
	Date { date: String },
	ExpiredDeleteMarker { enabled: bool },
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Noncurrent {
	noncurrent_days: i32,
	#[serde(skip_serializing_if = "Option::is_none")]
	newer_noncurrent_versions: Option<i32>,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Abort {
	days_after_initiation: i32,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Transition {
	days: i32,
	storage_class: String,
}

fn date(value: &str) -> Result<time::OffsetDateTime> {
	let value = time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).map_err(|_| invalid())?;
	if value.offset() != time::UtcOffset::UTC || value.hour() != 0 || value.minute() != 0 || value.second() != 0 || value.nanosecond() != 0 {
		return Err(invalid());
	}
	Ok(value)
}
pub(super) fn normalize(value: &Value) -> Result<Value> {
	let mut lifecycle: Lifecycle = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
	if lifecycle.rules.len() > 1000 {
		return Err(invalid());
	}
	let mut ids = std::collections::HashSet::new();
	for r in &mut lifecycle.rules {
		if r.id.is_empty()
			|| r.id.len() > 255
			|| !ids.insert(r.id.clone())
			|| r.filter.prefix.as_ref().is_some_and(|p| p.len() > 1024)
			|| r.filter.tags.len() > 10
		{
			return Err(invalid());
		}
		if r.filter.prefix.as_deref() == Some("") {
			r.filter.prefix = None;
		}
		r.filter.tags.sort_by(|a, b| a.key.cmp(&b.key));
		if r.filter.tags.iter().any(|t| t.key.is_empty() || t.key.len() > 128 || t.value.len() > 256) || r.filter.tags.windows(2).any(|p| p[0].key == p[1].key)
		{
			return Err(invalid());
		}
		if r.expiration.is_none() && r.noncurrent_version_expiration.is_none() && r.abort_incomplete_multipart_upload.is_none() && r.transitions.is_none() {
			return Err(invalid());
		}
		match &mut r.expiration {
			Some(Expiration::Days { days }) if *days < 1 => return Err(invalid()),
			Some(Expiration::ExpiredDeleteMarker { enabled: false }) => return Err(invalid()),
			Some(Expiration::Date { date: d }) => {
				*d = date(d)?.format(&time::format_description::well_known::Rfc3339).map_err(|_| invalid())?;
			}
			_ => {}
		}
		if r.noncurrent_version_expiration
			.as_ref()
			.is_some_and(|n| n.noncurrent_days < 1 || n.newer_noncurrent_versions.is_some_and(|v| !(1..=100).contains(&v)))
			|| r.abort_incomplete_multipart_upload.as_ref().is_some_and(|a| a.days_after_initiation < 1)
		{
			return Err(invalid());
		}
		if let Some(transitions) = &r.transitions
			&& (transitions.is_empty()
				|| transitions.len() > 16
				|| transitions.iter().any(|t| {
					t.days < 0
						|| t.storage_class.is_empty()
						|| t.storage_class.len() > 64
						|| !t.storage_class.bytes().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_')
				})) {
			return Err(invalid());
		}
	}
	serde_json::to_value(lifecycle).map_err(|_| invalid())
}

#[allow(deprecated)] // Read existing standard legacy Prefix; writes use Filter.
pub(super) async fn read(native: &Native) -> Result<Value> {
	let response = native
		.client
		.get_bucket_lifecycle_configuration()
		.bucket(&native.descriptor.bucket)
		.send()
		.await;
	let rules = match response {
		Ok(v) => v.rules.unwrap_or_default(),
		Err(e) if e.code() == Some("NoSuchLifecycleConfiguration") => Vec::new(),
		Err(e) => return Err(Error::request(&e, e.code())),
	};
	let mut result = Vec::new();
	for r in rules {
		if r.noncurrent_version_transitions.as_ref().is_some_and(|v| !v.is_empty()) {
			return Err(Error::local("NativeLifecycleFormUnverified"));
		}
		let mut filter = Filter {
			prefix: r.prefix,
			..Default::default()
		};
		if let Some(f) = r.filter {
			if f.object_size_greater_than.is_some() || f.object_size_less_than.is_some() {
				return Err(Error::local("NativeLifecycleFilterUnverified"));
			}
			filter.prefix = f.prefix;
			if let Some(t) = f.tag {
				filter.tags.push(Tag { key: t.key, value: t.value });
			}
			if let Some(a) = f.and {
				if a.object_size_greater_than.is_some() || a.object_size_less_than.is_some() {
					return Err(Error::local("NativeLifecycleFilterUnverified"));
				}
				filter.prefix = a.prefix;
				filter
					.tags
					.extend(a.tags.unwrap_or_default().into_iter().map(|t| Tag { key: t.key, value: t.value }));
			}
		}
		let expiration = if let Some(e) = r.expiration {
			if [e.days.is_some(), e.date.is_some(), e.expired_object_delete_marker.is_some()]
				.into_iter()
				.filter(|v| *v)
				.count() != 1
			{
				return Err(invalid());
			}
			Some(if let Some(days) = e.days {
				Expiration::Days { days }
			} else if let Some(d) = e.date {
				Expiration::Date {
					date: time::OffsetDateTime::from_unix_timestamp(d.secs())
						.map_err(|_| invalid())?
						.format(&time::format_description::well_known::Rfc3339)
						.map_err(|_| invalid())?,
				}
			} else {
				Expiration::ExpiredDeleteMarker {
					enabled: e.expired_object_delete_marker == Some(true),
				}
			})
		} else {
			None
		};
		let transitions = if let Some(ts) = r.transitions {
			let mut values = Vec::new();
			for t in ts {
				if t.date.is_some() {
					return Err(Error::local("NativeLifecycleTransitionUnverified"));
				}
				values.push(Transition {
					days: t.days.ok_or_else(invalid)?,
					storage_class: t.storage_class.ok_or_else(invalid)?.as_str().into(),
				});
			}
			(!values.is_empty()).then_some(values)
		} else {
			None
		};
		result.push(Rule {
			id: r.id.ok_or_else(invalid)?,
			enabled: match r.status.as_str() {
				"Enabled" => true,
				"Disabled" => false,
				_ => return Err(invalid()),
			},
			filter,
			expiration,
			noncurrent_version_expiration: r
				.noncurrent_version_expiration
				.map(|n| -> Result<Noncurrent> {
					Ok(Noncurrent {
						noncurrent_days: n.noncurrent_days.ok_or_else(invalid)?,
						newer_noncurrent_versions: n.newer_noncurrent_versions,
					})
				})
				.transpose()?,
			abort_incomplete_multipart_upload: r
				.abort_incomplete_multipart_upload
				.map(|a| -> Result<Abort> {
					Ok(Abort {
						days_after_initiation: a.days_after_initiation.ok_or_else(invalid)?,
					})
				})
				.transpose()?,
			transitions,
		});
	}
	normalize(&serde_json::to_value(Lifecycle { rules: result }).map_err(|_| invalid())?)
}

pub(super) async fn write(native: &Native, value: &Value) -> Result<()> {
	let lifecycle: Lifecycle = serde_json::from_value(normalize(value)?).map_err(|_| invalid())?;
	if lifecycle.rules.is_empty() {
		native
			.client
			.delete_bucket_lifecycle()
			.bucket(&native.descriptor.bucket)
			.send()
			.await
			.map_err(|e| Error::request(&e, e.code()))?;
		return Ok(());
	}
	let mut rules = Vec::new();
	for r in lifecycle.rules {
		let tags = r
			.filter
			.tags
			.into_iter()
			.map(|t| s3::Tag::builder().key(t.key).value(t.value).build().map_err(|_| invalid()))
			.collect::<Result<Vec<_>>>()?;
		let filter = if tags.len() > 1 || !tags.is_empty() && r.filter.prefix.is_some() {
			s3::LifecycleRuleFilter::builder()
				.and(s3::LifecycleRuleAndOperator::builder().set_prefix(r.filter.prefix).set_tags(Some(tags)).build())
				.build()
		} else if let Some(t) = tags.into_iter().next() {
			s3::LifecycleRuleFilter::builder().tag(t).build()
		} else {
			s3::LifecycleRuleFilter::builder().prefix(r.filter.prefix.unwrap_or_default()).build()
		};
		let expiration = r
			.expiration
			.map(|e| -> Result<s3::LifecycleExpiration> {
				match e {
					Expiration::Days { days } => Ok(s3::LifecycleExpiration::builder().days(days).build()),
					Expiration::ExpiredDeleteMarker { enabled } => Ok(s3::LifecycleExpiration::builder().expired_object_delete_marker(enabled).build()),
					Expiration::Date { date: d } => Ok(s3::LifecycleExpiration::builder().date(DateTime::from_secs(date(&d)?.unix_timestamp())).build()),
				}
			})
			.transpose()?;
		let transitions = r.transitions.map(|ts| {
			ts.into_iter()
				.map(|t| {
					s3::Transition::builder()
						.days(t.days)
						.storage_class(s3::TransitionStorageClass::from(t.storage_class.as_str()))
						.build()
				})
				.collect()
		});
		rules.push(
			s3::LifecycleRule::builder()
				.id(r.id)
				.status(if r.enabled {
					s3::ExpirationStatus::Enabled
				} else {
					s3::ExpirationStatus::Disabled
				})
				.filter(filter)
				.set_expiration(expiration)
				.set_noncurrent_version_expiration(r.noncurrent_version_expiration.map(|n| {
					s3::NoncurrentVersionExpiration::builder()
						.noncurrent_days(n.noncurrent_days)
						.set_newer_noncurrent_versions(n.newer_noncurrent_versions)
						.build()
				}))
				.set_abort_incomplete_multipart_upload(r.abort_incomplete_multipart_upload.map(|a| {
					s3::AbortIncompleteMultipartUpload::builder()
						.days_after_initiation(a.days_after_initiation)
						.build()
				}))
				.set_transitions(transitions)
				.build()
				.map_err(|_| invalid())?,
		);
	}
	native
		.client
		.put_bucket_lifecycle_configuration()
		.bucket(&native.descriptor.bucket)
		.lifecycle_configuration(
			s3::BucketLifecycleConfiguration::builder()
				.set_rules(Some(rules))
				.build()
				.map_err(|_| invalid())?,
		)
		.send()
		.await
		.map_err(|e| Error::request(&e, e.code()))?;
	Ok(())
}
