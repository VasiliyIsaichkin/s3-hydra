use super::{CipherEnvelope, config, config_schema::schema, journal::Context};
use crate::{
	security::KeyRing,
	state::{Result, StateError},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use secrecy::ExposeSecret;
use serde_json::Value;
use sha2::Digest;
use tokio_postgres::Transaction;
use uuid::Uuid;

pub fn order(kind: &str) -> u8 {
	match kind {
		"secrets" => 0,
		"users" => 1,
		"buckets" => 2,
		"policies" => 3,
		"principals" => 4,
		"keys" => 5,
		"credentials" => 6,
		"sources" => 7,
		"bindings" => 8,
		_ => 9,
	}
}
pub async fn prepare_bindings(tx: &Transaction<'_>, bindings: &[Uuid]) -> Result<()> {
	if bindings.is_empty() {
		return Ok(());
	}
	let rows = tx
		.query(
			"SELECT DISTINCT (value#>>'{}')::uuid FROM config_register WHERE entity_type='bindings' AND entity_id=ANY($1) AND field_path='bucket_id' ORDER BY 1",
			&[&bindings],
		)
		.await?;
	let buckets: Vec<Uuid> = rows.iter().map(|r| r.get(0)).collect();
	let locked = tx
		.query("SELECT id FROM virtual_bucket WHERE id=ANY($1) ORDER BY id FOR UPDATE", &[&buckets])
		.await?;
	if locked.len() != buckets.len() {
		return Err(StateError::Peer("PENDING_BUCKET"));
	}
	// Unique partial indexes cannot be deferred. Demote inside this transaction
	// before applying a valid replacement, irrespective of entity UUID ordering.
	tx.execute("UPDATE bucket_source b SET read_priority=NULL WHERE b.read_priority=0 AND b.bucket_id IN (SELECT (bucket.value#>>'{}')::uuid FROM config_register target JOIN config_register bucket ON bucket.entity_type='bindings' AND bucket.entity_id=target.entity_id AND bucket.field_path='bucket_id' JOIN config_register enabled ON enabled.entity_type='bindings' AND enabled.entity_id=target.entity_id AND enabled.field_path='desired_enabled' AND enabled.value='true'::jsonb WHERE target.entity_type='bindings' AND target.entity_id=ANY($1) AND target.field_path='read_priority' AND target.value='0'::jsonb)",&[&bindings]).await?;
	Ok(())
}
pub async fn check_bindings(tx: &Transaction<'_>, bindings: &[Uuid]) -> Result<()> {
	if bindings.is_empty() {
		return Ok(());
	}
	let invalid:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM bucket_source WHERE bucket_id IN (SELECT bucket_id FROM bucket_source WHERE id=ANY($1)) AND desired_enabled GROUP BY bucket_id HAVING count(*) FILTER(WHERE read_priority=0)<>1)",&[&bindings]).await?.get(0);
	if invalid {
		return Err(StateError::Peer("PRIMARY_SOURCE_INVARIANT"));
	}
	Ok(())
}
fn envelope(value: &Value) -> Result<CipherEnvelope> {
	let bytes = STANDARD
		.decode(value["cipher"].as_str().ok_or(StateError::Peer("CIPHER_FORMAT"))?)
		.map_err(|_| StateError::Peer("CIPHER_FORMAT"))?;
	CipherEnvelope::decode(bytes.as_slice()).map_err(|_| StateError::Peer("CIPHER_FORMAT"))
}

pub async fn hide(tx: &Transaction<'_>, kind: &str, id: Uuid) -> Result<()> {
	let sql = match kind {
		"users" => "UPDATE ui_user SET deleted=true,state='blocked' WHERE id=$1",
		"keys" => "UPDATE key_material SET deleted=true WHERE id=$1",
		"credentials" => "UPDATE backend_credential SET deleted=true WHERE profile_id=$1",
		"sources" => "UPDATE source_connection SET deleted=true WHERE id=$1",
		"buckets" => "UPDATE virtual_bucket SET deleted=true,state='blocked' WHERE id=$1",
		"sites" => "UPDATE site_metadata SET deleted=true WHERE id=$1",
		"bindings" => "UPDATE bucket_source SET configuration_blocked=true,desired_enabled=false,read_priority=NULL,applied_state='blocked' WHERE id=$1",
		_ => return Ok(()),
	};
	tx.execute(sql, &[&id]).await?;
	Ok(())
}

pub async fn prepare_namespaces(tx: &Transaction<'_>, entities: &std::collections::BTreeSet<(String, Uuid)>) -> Result<()> {
	for (kind, id) in entities {
		let exists: bool = tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM config_register WHERE entity_type=$1 AND entity_id=$2)",
				&[&kind, &id],
			)
			.await?
			.get(0);
		if !exists {
			hide(tx, kind, *id).await?;
			continue;
		}
		if kind == "sources" {
			tx.execute("UPDATE source_connection s SET deleted=true WHERE id=$1 AND jsonb_build_array(s.normalized_endpoint,s.bucket_name) IS DISTINCT FROM (SELECT jsonb_build_array(max(value#>>'{}') FILTER(WHERE field_path='normalized_endpoint'),max(value#>>'{}') FILTER(WHERE field_path='bucket_name')) FROM config_register WHERE entity_type='sources' AND entity_id=$1)", &[&id]).await?;
			continue;
		}
		let (table, column) = match kind.as_str() {
			"users" => ("ui_user", "normalized_login"),
			"keys" => ("key_material", "access_key_id"),
			"buckets" => ("virtual_bucket", "client_name"),
			"sites" => ("site_metadata", "name"),
			_ => continue,
		};
		tx.execute(&format!("UPDATE {table} t SET deleted=true WHERE id=$1 AND {column} IS DISTINCT FROM (SELECT value#>>'{{}}' FROM config_register WHERE entity_type=$2 AND entity_id=$1 AND field_path=$3)"),&[&id,&kind,&column]).await?;
	}
	Ok(())
}

async fn prepare_binding_retirement(tx: &Transaction<'_>, id: Uuid, record: &mut Value) -> Result<()> {
	let bucket = record["bucket_id"]
		.as_str()
		.and_then(|v| Uuid::parse_str(v).ok())
		.ok_or(StateError::Configuration)?;
	let deleted: bool = tx
		.query_opt("SELECT deleted FROM virtual_bucket WHERE id=$1", &[&bucket])
		.await?
		.ok_or(StateError::Peer("PENDING_BUCKET"))?
		.get(0);
	if deleted {
		record["desired_enabled"] = Value::Bool(false);
		record["read_priority"] = Value::Null;
		return Ok(());
	}
	if record["desired_enabled"] != false {
		return Ok(());
	}
	let current = tx
		.query_opt("SELECT bucket_id,source_id,desired_enabled FROM bucket_source WHERE id=$1", &[&id])
		.await?;
	if let Some(row) = current
		&& row.get::<_, bool>(2)
		&& crate::state::topology::blocker(tx, row.get(0), Some(row.get(1))).await?.is_some()
	{
		return Err(StateError::Peer("PENDING_TOPOLOGY_RETIREMENT"));
	}
	Ok(())
}
pub async fn project(tx: &Transaction<'_>, context: Context, keyring: &KeyRing, kind: &str, id: Uuid, aggregate_etag: bool) -> Result<()> {
	let value: Value = tx
		.query_one(
			"SELECT COALESCE(jsonb_object_agg(field_path,value),'{}') FROM config_register WHERE entity_type=$1 AND entity_id=$2",
			&[&kind, &id],
		)
		.await?
		.get(0);
	if value.as_object().is_some_and(|v| v.is_empty()) {
		return hide(tx, kind, id).await;
	}
	if kind == "secrets" {
		let cipher = envelope(&value["cipher"])?;
		let _checked = config::open(keyring, context.installation, &cipher)?;
		if !matches!(cipher.purpose.as_str(), "own_key" | "provider_key") || cipher.secret_id != id.as_bytes() {
			return Err(StateError::Peer("SECRET_PURPOSE"));
		}
		let owner = super::wire::uuid(&cipher.owner_id).map_err(|_| StateError::Peer("SECRET_OWNER"))?;
		let key = Uuid::parse_str(&cipher.key_id).map_err(|_| StateError::Peer("SECRET_KEY"))?;
		tx.execute("INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext) VALUES($1,$2,$3,'credential_aead_v1',$4,$5,$6) ON CONFLICT(id) DO UPDATE SET purpose=excluded.purpose,owner_id=excluded.owner_id,algorithm=excluded.algorithm,key_id=excluded.key_id,nonce=excluded.nonce,ciphertext=excluded.ciphertext,generation=encrypted_secret.generation+1",&[&id,&cipher.purpose,&owner,&key,&cipher.nonce,&cipher.ciphertext_and_tag]).await?;
		super::control::baseline(tx, kind, id).await?;
		return Ok(());
	}
	let schema = schema(kind).ok_or(StateError::Peer("CONFIG_ENTITY_UNKNOWN"))?;
	if schema.fields.split(',').any(|f| value.get(f).is_none() && f != "partition_background") {
		return Err(StateError::Peer("PENDING_CONFIGURATION_FIELDS"));
	}
	let mut record = value.clone();
	if kind == "policies" && record.get("partition_background").is_none() {
		record["partition_background"] = serde_json::json!("defer");
	}
	record[schema.key] = if kind == "settings" {
		Value::Bool(true)
	} else {
		Value::String(id.to_string())
	};
	// A bucket's imported catalog is published only by CatalogReady, never config.
	// A binding's applied state is published only by BindingState.
	if aggregate_etag && record.get("public_revision").is_some() {
		let old = if schema.key == "singleton" {
			tx.query_opt(&schema.select(), &[]).await?
		} else {
			tx.query_opt(&schema.select(), &[&id]).await?
		};
		if let Some(old) = old {
			let old: Value = old.get(0);
			let mut changed = schema
				.fields
				.split(',')
				.filter(|f| !matches!(*f, "public_revision" | "policy_revision"))
				.any(|f| old.get(f) != record.get(f));
			for field in ["grants", "client_binding"] {
				if let Some(extra) = value.get(field) {
					let hash = sha2::Sha256::digest(serde_json::to_vec(extra).map_err(|_| StateError::Configuration)?).to_vec();
					let baseline = tx
						.query_opt(
							"SELECT semantic_hash::bytea FROM config_capture_baseline WHERE entity_type=$1 AND entity_id=$2 AND field_path=$3",
							&[&kind, &id, &field],
						)
						.await?;
					changed |= baseline.is_none_or(|r| r.get::<_, Vec<u8>>(0) != hash);
				}
			}
			record["public_revision"] = if changed {
				serde_json::json!(Uuid::new_v4())
			} else {
				old["public_revision"].clone()
			};
		}
	}
	let retiring_bucket = kind == "buckets" && record["deleted"] == true && record["state"] == "deleted";
	if retiring_bucket {
		let existing = tx.query_opt("SELECT deleted FROM virtual_bucket WHERE id=$1 FOR UPDATE", &[&id]).await?;
		if existing.is_some_and(|row| !row.get::<_, bool>(0)) && crate::state::topology::blocker(tx, id, None).await?.is_some() {
			return Err(StateError::Peer("PENDING_TOPOLOGY_RETIREMENT"));
		}
	}
	if kind == "bindings" {
		prepare_binding_retirement(tx, id, &mut record).await?;
	}
	tx.execute(&schema.upsert(), &[&record]).await?;
	if retiring_bucket {
		crate::state::topology::disable_bindings(tx, id, None).await?;
	}
	if kind == "bindings" {
		tx.execute(
			"UPDATE bucket_source SET applied_state=CASE WHEN desired_enabled THEN 'initializing' ELSE 'disabled' END
			 WHERE id=$1 AND NOT configuration_blocked AND (applied_state='disabled')=desired_enabled",
			&[&id],
		)
		.await?;
	}
	if kind == "users" {
		let needs_password:bool=tx.query_one("SELECT NOT EXISTS(SELECT 1 FROM local_credential l JOIN config_register r ON r.entity_type='users' AND r.entity_id=l.user_id AND r.field_path='password' WHERE l.user_id=$1 AND l.changed_clock IS NOT DISTINCT FROM r.clock)",&[&id]).await?.get(0);
		if needs_password {
			if let Some(value) = value.get("password") {
				let cipher = envelope(value)?;
				let password = config::open(keyring, context.installation, &cipher)?;
				if cipher.purpose != "peer_local_password" || cipher.owner_id != id.as_bytes() || !password.expose_secret().starts_with("$argon2id$") {
					return Err(StateError::Peer("PASSWORD_CONTRACT"));
				}
				tx.execute(
				"INSERT INTO local_credential(user_id,password_hash,changed_clock) SELECT $1,$2,clock FROM config_register WHERE entity_type='users' AND entity_id=$1 AND field_path='password' ON CONFLICT(user_id) DO UPDATE SET password_hash=excluded.password_hash,changed_clock=excluded.changed_clock",
				&[&id, &password.expose_secret()],
			)
			.await?;
			} else {
				return Err(StateError::Peer("PENDING_PASSWORD"));
			}
		}
	}
	if matches!(kind, "principals" | "keys") {
		let grants = value["grants"].as_array().ok_or(StateError::Peer("PENDING_GRANTS"))?;
		if grants.len() > 1000 {
			return Err(StateError::Peer("GRANT_LIMIT"));
		}
		let (table, col) = if kind == "keys" {
			("key_grant", "key_material_id")
		} else {
			("bucket_grant", "principal_id")
		};
		tx.execute(&format!("DELETE FROM {table} WHERE {col}=$1"), &[&id]).await?;
		for grant in grants {
			let bucket = Uuid::parse_str(grant["bucket_id"].as_str().ok_or(StateError::Peer("GRANT_BUCKET"))?).map_err(|_| StateError::Peer("GRANT_BUCKET"))?;
			let mode = grant["mode"].as_str().ok_or(StateError::Peer("GRANT_MODE"))?;
			let simple = grant["simple_access"].as_str();
			let operations: Vec<&str> = grant["operations"]
				.as_array()
				.ok_or(StateError::Peer("GRANT_OPERATIONS"))?
				.iter()
				.map(|v| v.as_str().ok_or(StateError::Peer("GRANT_OPERATION")))
				.collect::<Result<_>>()?;
			if operations.len() > 64 {
				return Err(StateError::Peer("GRANT_LIMIT"));
			}
			tx.execute(
				&format!("INSERT INTO {table}({col},bucket_id,mode,simple_access,operations) VALUES($1,$2,$3,$4,$5)"),
				&[&id, &bucket, &mode, &simple, &operations],
			)
			.await?;
		}
	}
	if kind == "keys" {
		let binding = value.get("client_binding").ok_or(StateError::Peer("PENDING_CLIENT_BINDING"))?;
		if binding.is_null() {
			tx.execute("DELETE FROM client_key_binding WHERE key_material_id=$1", &[&id]).await?;
		} else {
			let principal = Uuid::parse_str(binding["principal_id"].as_str().ok_or(StateError::Peer("BINDING_PRINCIPAL"))?)
				.map_err(|_| StateError::Peer("BINDING_PRINCIPAL"))?;
			let enabled = binding["enabled"].as_bool().ok_or(StateError::Peer("BINDING_ENABLED"))?;
			tx.execute("INSERT INTO client_key_binding(key_material_id,principal_id,enabled) VALUES($1,$2,$3) ON CONFLICT(key_material_id) DO UPDATE SET principal_id=excluded.principal_id,enabled=excluded.enabled",&[&id,&principal,&enabled]).await?;
		}
	}
	// No session/counter/lease replication. Existing sessions recheck this generation.
	tx.execute("UPDATE management_collection SET revision=$1 WHERE name=$2", &[&Uuid::new_v4(), &kind])
		.await?;
	super::control::baseline(tx, kind, id).await?;
	Ok(())
}
