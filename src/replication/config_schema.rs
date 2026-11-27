//! The peer configuration protocol is a whitelist, not a SQL-table replication API.
//! Column names below are compile-time constants. Each scalar has its own clock.
pub struct Schema {
	pub table: &'static str,
	pub key: &'static str,
	pub fields: &'static str,
	pub counters: &'static [&'static str],
}
pub fn schema(kind: &str) -> Option<Schema> {
	let (table, key, fields, counters): (_, _, _, &[&str]) = match kind {
		"users" => (
			"ui_user",
			"id",
			"normalized_login,display_name,role,state,auth_generation,desired_revision,deleted,created_at,public_revision",
			&["auth_generation", "desired_revision"],
		),
		"principals" => (
			"s3_principal",
			"id",
			"label,state,desired_revision,deleted,created_at,public_revision",
			&["desired_revision"],
		),
		"keys" => (
			"key_material",
			"id",
			"access_key_id,encrypted_secret_id,kind,generation,expires_at,revoked_at,desired_revision,deleted,label,created_at,public_revision",
			&["generation", "desired_revision"],
		),
		"credentials" => (
			"backend_credential",
			"profile_id",
			"key_material_id,label,generation,created_at,public_revision,apply_state,applied_generation,deleted",
			&["generation", "applied_generation"],
		),
		"sources" => (
			"source_connection",
			"id",
			"endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,config_generation,desired_revision,deleted,label,public_revision",
			&["config_generation", "desired_revision"],
		),
		"buckets" => (
			"virtual_bucket",
			"id",
			"client_name,display_name,desired_revision,applied_revision,capability_generation,state,deleted,public_revision,policy_revision,catalog_epoch",
			&["desired_revision", "applied_revision", "capability_generation"],
		),
		"policies" => (
			"bucket_policy",
			"bucket_id",
			"conflict_mode,versioning_mode,import_existing_versions,native_settings,effective_versioning,native_audit_interval_seconds,partition_background",
			&["native_audit_interval_seconds"],
		),
		"bindings" => (
			"bucket_source",
			"id",
			"bucket_id,source_id,observe_external,read_priority,desired_enabled,admitted_capability_revision,public_revision,mode_epoch,scan_interval_seconds",
			&["admitted_capability_revision", "mode_epoch", "scan_interval_seconds"],
		),
		"sites" => ("site_metadata", "id", "name,public_revision,deleted", &[]),
		"settings" => ("auth_settings", "singleton", "client_auth_mode,public_revision", &[]),
		_ => return None,
	};
	Some(Schema { table, key, fields, counters })
}
impl Schema {
	pub fn valid(&self, field: &str, value: &serde_json::Value) -> bool {
		if !self.allowed(field) {
			return false;
		}
		if self.counters.contains(&field) {
			return (field == "admitted_capability_revision" && value.is_null())
				|| value.as_str().is_some_and(|v| {
					!v.is_empty() && (v == "0" || !v.starts_with('0')) && v.bytes().all(|b| b.is_ascii_digit()) && v.parse::<i64>().is_ok_and(|v| v >= 0)
				});
		}
		if matches!(field, "deleted" | "desired_enabled" | "observe_external" | "import_existing_versions") {
			return value.is_boolean();
		}
		if field == "read_priority" {
			return value.is_null() || value.as_u64().is_some_and(|v| v <= i32::MAX as u64);
		}
		if field == "native_settings" {
			return value.is_object() && bounded_json(value, 8192);
		}
		if value.is_null() {
			return matches!(field, "credential_id" | "expires_at" | "revoked_at");
		}
		let Some(text) = value.as_str() else { return false };
		if self.table == "site_metadata" && field == "name" {
			return (1..=200).contains(&text.chars().count());
		}
		if matches!(
			field,
			"encrypted_secret_id" | "key_material_id" | "credential_id" | "bucket_id" | "source_id" | "public_revision" | "policy_revision" | "catalog_epoch"
		) {
			return uuid::Uuid::parse_str(text).is_ok_and(|v| !v.is_nil());
		}
		if matches!(field, "created_at" | "expires_at" | "revoked_at") {
			return time::OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339).is_ok();
		}
		text.len() <= 262144
	}
	pub fn allowed(&self, field: &str) -> bool {
		self.fields.split(',').any(|v| v == field)
	}
	pub fn select(&self) -> String {
		let fields = self
			.fields
			.split(',')
			.map(|name| {
				let cast = if self.counters.contains(&name) { "::text" } else { "" };
				format!("'{name}',{name}{cast}")
			})
			.collect::<Vec<_>>()
			.join(",");
		let filter = if self.key == "singleton" {
			"singleton".to_owned()
		} else {
			format!("{}=$1", self.key)
		};
		format!("SELECT jsonb_build_object({fields}) FROM {} WHERE {filter}", self.table)
	}
	pub fn upsert(&self) -> String {
		let cols = format!("{},{}", self.key, self.fields);
		let updates = self.fields.split(',').map(|f| format!("{f}=excluded.{f}")).collect::<Vec<_>>().join(",");
		format!(
			"INSERT INTO {}({cols}) SELECT {cols} FROM jsonb_populate_record(NULL::{},$1) ON CONFLICT({}) DO UPDATE SET {updates}",
			self.table, self.table, self.key
		)
	}
}
pub fn bounded_json(value: &serde_json::Value, mut nodes: usize) -> bool {
	let mut pending = vec![value];
	while let Some(value) = pending.pop() {
		if nodes == 0 {
			return false;
		}
		nodes -= 1;
		match value {
			serde_json::Value::Array(values) => {
				if values.len() > nodes {
					return false;
				}
				pending.extend(values);
			}
			serde_json::Value::Object(values) => {
				if values.len() > nodes {
					return false;
				}
				pending.extend(values.values());
			}
			_ => {}
		}
	}
	true
}
