use super::{ObjectService, model::unavailable};
use s3s::S3Result;
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
	Never,
	Enabled,
	Suspended,
}
impl Mode {
	pub fn sql(self) -> &'static str {
		match self {
			Self::Never => "never_enabled",
			Self::Enabled => "enabled",
			Self::Suspended => "suspended",
		}
	}
}

/// Configuration evidence is generation-bound and includes temporarily unavailable bindings.
/// This does not change native settings or infer mode from a desired flag.
pub async fn resolve(service: &ObjectService, bucket: Uuid) -> S3Result<Mode> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let policy = tx
		.query_one(
			"SELECT versioning_mode,effective_versioning FROM bucket_policy WHERE bucket_id=$1 FOR UPDATE",
			&[&bucket],
		)
		.await
		.map_err(unavailable)?;
	let rows = tx
		.query(
			r#"SELECT e.feature FROM bucket_source b
	 JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id
	 LEFT JOIN capability_evidence e ON e.source_id=s.id AND e.config_generation=s.config_generation
	 AND e.credential_generation=c.generation AND e.operation='GetBucketVersioning'
	 AND e.feature IN ('native_never_enabled','native_enabled','native_suspended')
	 AND e.state='supported' AND e.evidence_level='configuration_read'
	 WHERE b.bucket_id=$1 AND b.desired_enabled AND b.applied_state IN ('active','initializing','blocked')
	 AND NOT s.deleted AND NOT c.deleted ORDER BY b.source_id"#,
			&[&bucket],
		)
		.await
		.map_err(unavailable)?;
	let first = rows
		.first()
		.and_then(|r| r.get::<_, Option<String>>(0))
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	if rows.iter().any(|r| r.get::<_, Option<String>>(0).as_deref() != Some(&first)) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let mode = match first.as_str() {
		"native_never_enabled" => Mode::Never,
		"native_enabled" => Mode::Enabled,
		"native_suspended" => Mode::Suspended,
		_ => return Err(s3s::s3_error!(ServiceUnavailable)),
	};
	if (policy.get::<_, String>(0) == "on") != (mode == Mode::Enabled) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	if policy.get::<_, String>(1) != mode.sql() {
		tx.execute("UPDATE bucket_policy SET effective_versioning=$2 WHERE bucket_id=$1", &[&bucket, &mode.sql()])
			.await
			.map_err(unavailable)?;
	}
	tx.commit().await.map_err(unavailable)?;
	Ok(mode)
}
