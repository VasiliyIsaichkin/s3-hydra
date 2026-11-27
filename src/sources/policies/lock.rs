use super::{Error, Native, Result, invalid};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{DefaultRetention, ObjectLockConfiguration, ObjectLockEnabled, ObjectLockRetentionMode, ObjectLockRule},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Lock {
	enabled: bool,
	default_retention: Option<Retention>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Retention {
	mode: String,
	unit: String,
	value: i32,
}

pub(super) fn normalize(value: &Value) -> Result<Value> {
	if value.get("defaultRetention").is_none() {
		return Err(invalid());
	}
	let lock: Lock = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
	if let Some(r) = &lock.default_retention
		&& (!lock.enabled || !["GOVERNANCE", "COMPLIANCE"].contains(&r.mode.as_str()) || !["days", "years"].contains(&r.unit.as_str()) || r.value < 1)
	{
		return Err(invalid());
	}
	serde_json::to_value(lock).map_err(|_| invalid())
}

pub(super) fn allows(current: &Value, desired: &Value) -> bool {
	let (Ok(current), Ok(desired)) = (serde_json::from_value::<Lock>(current.clone()), serde_json::from_value::<Lock>(desired.clone())) else {
		return false;
	};
	// Bucket enablement is an external prerequisite. This path manages defaults.
	if current.enabled != desired.enabled {
		return false;
	}
	match (&current.default_retention, &desired.default_retention) {
		(None, _) => true,
		(Some(_), None) => false,
		(Some(old), Some(new)) => old.unit == new.unit && new.value >= old.value && (old.mode != "COMPLIANCE" || new.mode == "COMPLIANCE"),
	}
}

pub(super) async fn read(native: &Native) -> Result<Value> {
	let result = native.client.get_object_lock_configuration().bucket(&native.descriptor.bucket).send().await;
	let response = match result {
		Ok(v) => v,
		Err(e) if matches!(e.code(), Some("ObjectLockConfigurationNotFoundError" | "NoSuchObjectLockConfiguration")) => {
			return Ok(json!({"enabled":false,"defaultRetention":null}));
		}
		Err(e) => return Err(Error::request(&e, e.code())),
	};
	let config = response.object_lock_configuration.ok_or_else(invalid)?;
	let enabled = match config.object_lock_enabled.as_ref().map(|s| s.as_str()) {
		Some("Enabled") => true,
		None => false,
		_ => return Err(invalid()),
	};
	let retention = if let Some(r) = config.rule.and_then(|r| r.default_retention) {
		if r.default_event_hold.is_some() {
			return Err(Error::local("NativeEventRetentionUnverified"));
		}
		let mode = r.mode.ok_or_else(invalid)?.as_str().to_owned();
		let (unit, value) = match (r.days, r.years) {
			(Some(v), None) => ("days", v),
			(None, Some(v)) => ("years", v),
			_ => return Err(invalid()),
		};
		Some(Retention {
			mode,
			unit: unit.into(),
			value,
		})
	} else {
		None
	};
	normalize(
		&serde_json::to_value(Lock {
			enabled,
			default_retention: retention,
		})
		.map_err(|_| invalid())?,
	)
}

pub(super) async fn write(native: &Native, value: &Value) -> Result<()> {
	let lock: Lock = serde_json::from_value(normalize(value)?).map_err(|_| invalid())?;
	if !lock.enabled {
		return Err(Error::local("ObjectLockEnablementExternal"));
	}
	let retention = lock.default_retention.map(|r| {
		DefaultRetention::builder()
			.mode(ObjectLockRetentionMode::from(r.mode.as_str()))
			.set_days((r.unit == "days").then_some(r.value))
			.set_years((r.unit == "years").then_some(r.value))
			.build()
	});
	let configuration = ObjectLockConfiguration::builder()
		.object_lock_enabled(ObjectLockEnabled::Enabled)
		.rule(ObjectLockRule::builder().set_default_retention(retention).build())
		.build();
	native
		.client
		.put_object_lock_configuration()
		.bucket(&native.descriptor.bucket)
		.object_lock_configuration(configuration)
		.send()
		.await
		.map_err(|e| Error::request(&e, e.code()))?;
	Ok(())
}
