use super::registry::Source;

/// A denial alone does not identify protection. Confirm it through standard
/// read-only APIs; lack of permission or a network error remains unknown.
pub async fn confirmed(source: &Source, key: &str, version: Option<&str>) -> bool {
	let client = &source.native.client;
	let bucket = &source.native.descriptor.bucket;
	let hold = client
		.get_object_legal_hold()
		.bucket(bucket)
		.key(key)
		.set_version_id(version.map(str::to_owned))
		.send()
		.await;
	if hold
		.as_ref()
		.ok()
		.and_then(|v| v.legal_hold())
		.and_then(|v| v.status())
		.is_some_and(|s| s.as_str() == "ON")
	{
		return true;
	}
	let retention = client
		.get_object_retention()
		.bucket(bucket)
		.key(key)
		.set_version_id(version.map(str::to_owned))
		.send()
		.await;
	retention.as_ref().ok().and_then(|v| v.retention()).is_some_and(|r| {
		r.mode().is_some_and(|m| matches!(m.as_str(), "COMPLIANCE" | "GOVERNANCE"))
			&& r.retain_until_date()
				.is_some_and(|t| t.as_secs_f64() > time::OffsetDateTime::now_utc().unix_timestamp() as f64)
	})
}
