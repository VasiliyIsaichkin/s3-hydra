use super::{ApiError, Result};
use serde_json::Value;
use uuid::Uuid;
pub fn text(value: &str, min: usize, max: usize) -> Result<()> {
	let n = value.chars().count();
	if n < min || n > max {
		return Err(ApiError::invalid());
	}
	Ok(())
}
pub fn fields(value: &Value, allowed: &[&str], required: &[&str]) -> Result<()> {
	let object = value.as_object().ok_or(ApiError::invalid())?;
	if object.keys().any(|k| !allowed.contains(&k.as_str())) || required.iter().any(|k| !object.contains_key(*k)) {
		return Err(ApiError::invalid());
	}
	Ok(())
}
pub fn string<'a>(value: &'a Value, key: &str, min: usize, max: usize) -> Result<&'a str> {
	let s = value[key].as_str().ok_or(ApiError::invalid())?;
	text(s, min, max)?;
	Ok(s)
}
pub fn id(value: &Value, key: &str) -> Result<Uuid> {
	Uuid::parse_str(string(value, key, 36, 36)?).map_err(|_| ApiError::invalid())
}
pub fn boolean(value: &Value, key: &str, default: bool) -> Result<bool> {
	value.get(key).map_or(Ok(default), |v| v.as_bool().ok_or(ApiError::invalid()))
}
pub const OPERATIONS: &[&str] = &[
	"list_bucket",
	"get_object",
	"head_object",
	"put_object",
	"delete_object",
	"copy_object",
	"multipart_write",
	"list_multipart",
	"list_versions",
	"get_version",
	"delete_version",
];
pub fn grants(value: &Value, min: usize) -> Result<()> {
	let list = value.as_array().ok_or(ApiError::invalid())?;
	if list.len() < min || list.len() > 1000 {
		return Err(ApiError::invalid());
	}
	let mut ids = std::collections::HashSet::new();
	for grant in list {
		if !ids.insert(id(grant, "bucketId")?) {
			return Err(ApiError::invalid());
		}
		match grant["mode"].as_str() {
			Some("simple") => {
				fields(grant, &["bucketId", "mode", "access"], &["bucketId", "mode", "access"])?;
				if ![Some("read_only"), Some("read_write")].contains(&grant["access"].as_str()) {
					return Err(ApiError::invalid());
				}
			}
			Some("advanced") => {
				fields(grant, &["bucketId", "mode", "operations"], &["bucketId", "mode", "operations"])?;
				let ops = grant["operations"].as_array().ok_or(ApiError::invalid())?;
				let mut seen = std::collections::HashSet::new();
				for op in ops {
					let op = op.as_str().ok_or(ApiError::invalid())?;
					if !OPERATIONS.contains(&op) || !seen.insert(op) {
						return Err(ApiError::invalid());
					}
				}
			}
			_ => return Err(ApiError::invalid()),
		}
	}
	Ok(())
}
pub fn role(value: &Value) -> Result<&str> {
	let role = string(value, "role", 1, 20)?;
	if !["full_access", "read_only"].contains(&role) {
		return Err(ApiError::invalid());
	}
	Ok(role)
}
pub fn supplied_etag(headers: &axum::http::HeaderMap) -> Result<&str> {
	let supplied = headers
		.get("if-match")
		.ok_or(ApiError::new(428, "RevisionRequired"))?
		.to_str()
		.map_err(|_| ApiError::invalid())?;
	if headers.get_all("if-match").iter().count() != 1
		|| supplied.len() < 3
		|| supplied.len() > 130
		|| !supplied.starts_with('"')
		|| !supplied.ends_with('"')
		|| !supplied[1..supplied.len() - 1]
			.bytes()
			.all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b))
	{
		return Err(ApiError::invalid());
	}
	Ok(supplied)
}
pub fn etag(headers: &axum::http::HeaderMap, revision: &Value) -> Result<()> {
	let supplied = supplied_etag(headers)?;
	if supplied != format!("\"{}\"", revision.as_str().ok_or(ApiError::invalid())?) {
		return Err(ApiError::new(412, "StaleRevision"));
	}
	Ok(())
}
