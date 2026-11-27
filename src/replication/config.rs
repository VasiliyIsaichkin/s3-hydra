use super::{CipherEnvelope, Clock, ConfigMutation, EventPayload, config_mutation::Value as WireValue, config_schema::schema, event_payload::Record, journal};
use crate::{
	security::{Envelope, KeyRing, SecretContext},
	state::{Result, StateError},
};
use prost::Message;
use secrecy::{ExposeSecret, SecretString};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub fn cipher(context: &SecretContext, envelope: Envelope) -> CipherEnvelope {
	CipherEnvelope {
		algorithm: "AES-256-GCM".into(),
		key_id: envelope.key_id.to_string(),
		nonce: envelope.nonce,
		ciphertext_and_tag: envelope.ciphertext,
		secret_id: context.id.as_bytes().to_vec(),
		purpose: context.purpose.clone(),
		owner_id: context.owner.as_bytes().to_vec(),
		format_version: 1,
	}
}
pub fn open(keyring: &KeyRing, installation: Uuid, value: &CipherEnvelope) -> Result<SecretString> {
	let key = Uuid::parse_str(&value.key_id).map_err(|_| StateError::Peer("CIPHER_KEY_ID"))?;
	if !keyring.contains_key(key) {
		return Err(StateError::Peer("MISSING_MASTER_KEY"));
	}
	if value.algorithm != "AES-256-GCM" || value.nonce.len() != 12 || value.ciphertext_and_tag.len() < 16 || value.format_version != 1 {
		return Err(StateError::Peer("CIPHER_FORMAT"));
	}
	let context = SecretContext {
		installation,
		id: super::wire::uuid(&value.secret_id).map_err(|_| StateError::Peer("CIPHER_ID"))?,
		owner: super::wire::uuid(&value.owner_id).map_err(|_| StateError::Peer("CIPHER_OWNER"))?,
		purpose: value.purpose.clone(),
	};
	keyring
		.decrypt(
			&context,
			&Envelope {
				key_id: key,
				nonce: value.nonce.clone(),
				ciphertext: value.ciphertext_and_tag.clone(),
			},
		)
		.map_err(|_| StateError::Peer("CIPHER_AUTHENTICATION_FAILED"))
}
struct Field {
	kind: &'static str,
	id: Uuid,
	name: String,
	value: WireValue,
	hash: Vec<u8>,
}
impl Field {
	fn public(kind: &'static str, id: Uuid, name: &str, value: Value) -> Result<Self> {
		let bytes = serde_json::to_vec(&value).map_err(|_| StateError::Configuration)?;
		Ok(Self {
			kind,
			id,
			name: name.into(),
			hash: Sha256::digest(&bytes).to_vec(),
			value: WireValue::ValidatedJson(bytes),
		})
	}
}
async fn public(tx: &Transaction<'_>, kind: &'static str, id: Uuid, fields: &mut Vec<Field>) -> Result<()> {
	let schema = schema(kind).ok_or(StateError::Configuration)?;
	let sql = schema.select();
	let row = if kind == "settings" {
		tx.query_opt(&sql, &[]).await?
	} else {
		tx.query_opt(&sql, &[&id]).await?
	};
	if let Some(row) = row {
		let value: Value = row.get(0);
		for (name, value) in value.as_object().ok_or(StateError::Configuration)? {
			fields.push(Field::public(kind, id, name, value.clone())?);
		}
	}
	Ok(())
}
async fn key(tx: &Transaction<'_>, id: Uuid, fields: &mut Vec<Field>) -> Result<()> {
	let row=tx.query_one("SELECT e.id,e.purpose,e.owner_id,e.algorithm,e.key_id,e.nonce,e.ciphertext,e.schema_version FROM encrypted_secret e JOIN key_material k ON k.encrypted_secret_id=e.id WHERE k.id=$1",&[&id]).await?;
	if row.get::<_, String>(3) != "credential_aead_v1" {
		return Err(StateError::Peer("CIPHER_FORMAT"));
	}
	let value = CipherEnvelope {
		secret_id: row.get::<_, Uuid>(0).as_bytes().to_vec(),
		purpose: row.get(1),
		owner_id: row.get::<_, Uuid>(2).as_bytes().to_vec(),
		algorithm: "AES-256-GCM".into(),
		key_id: row.get::<_, Uuid>(4).to_string(),
		nonce: row.get(5),
		ciphertext_and_tag: row.get(6),
		format_version: row.get::<_, i32>(7) as u32,
	};
	let secret_id = super::wire::uuid(&value.secret_id).map_err(|_| StateError::Configuration)?;
	fields.push(Field {
		kind: "secrets",
		id: secret_id,
		name: "cipher".into(),
		hash: Sha256::digest(value.encode_to_vec()).to_vec(),
		value: WireValue::SensitiveValue(value),
	});
	public(tx, "keys", id, fields).await?;
	let grants:Value=tx.query_one("SELECT COALESCE(jsonb_agg(jsonb_build_object('bucket_id',bucket_id,'mode',mode,'simple_access',simple_access,'operations',operations) ORDER BY bucket_id),'[]') FROM key_grant WHERE key_material_id=$1",&[&id]).await?.get(0);
	fields.push(Field::public("keys", id, "grants", grants)?);
	let binding: Value = tx
		.query_one(
			"SELECT COALESCE((SELECT jsonb_build_object('principal_id',principal_id,'enabled',enabled) FROM client_key_binding WHERE key_material_id=$1),'null')",
			&[&id],
		)
		.await?
		.get(0);
	fields.push(Field::public("keys", id, "client_binding", binding)?);
	Ok(())
}

/// Called inside the actual mutation transaction. This never reads later state.
pub async fn capture(tx: &Transaction<'_>, keyring: &KeyRing, kind: &str, id: Uuid, action: Uuid) -> Result<()> {
	let Some(context) = journal::context(tx).await? else { return Ok(()) };
	let mut fields = Vec::new();
	match kind {
		"users" => {
			public(tx, "users", id, &mut fields).await?;
			if let Some(row) = tx.query_opt("SELECT password_hash FROM local_credential WHERE user_id=$1", &[&id]).await? {
				let password = SecretString::from(row.get::<_, String>(0));
				let hash = Sha256::digest(password.expose_secret().as_bytes()).to_vec();
				let old = tx
					.query_opt(
						"SELECT semantic_hash::bytea FROM config_capture_baseline WHERE entity_type='users' AND entity_id=$1 AND field_path='password'",
						&[&id],
					)
					.await?;
				if old.is_none_or(|r| r.get::<_, Vec<u8>>(0) != hash) {
					let sc = SecretContext {
						installation: context.installation,
						id: Uuid::new_v4(),
						owner: id,
						purpose: "peer_local_password".into(),
					};
					let envelope = keyring.encrypt(&sc, &password).map_err(|_| StateError::Peer("MASTER_KEY_UNAVAILABLE"))?;
					fields.push(Field {
						kind: "users",
						id,
						name: "password".into(),
						hash,
						value: WireValue::SensitiveValue(cipher(&sc, envelope)),
					});
				}
			}
		}
		"principals" => {
			public(tx, "principals", id, &mut fields).await?;
			let grants:Value=tx.query_one("SELECT COALESCE(jsonb_agg(jsonb_build_object('bucket_id',bucket_id,'mode',mode,'simple_access',simple_access,'operations',operations) ORDER BY bucket_id),'[]') FROM bucket_grant WHERE principal_id=$1",&[&id]).await?.get(0);
			fields.push(Field::public("principals", id, "grants", grants)?);
		}
		"keys" => key(tx, id, &mut fields).await?,
		"credentials" => {
			let material: Uuid = tx
				.query_one("SELECT key_material_id FROM backend_credential WHERE profile_id=$1", &[&id])
				.await?
				.get(0);
			key(tx, material, &mut fields).await?;
			public(tx, "credentials", id, &mut fields).await?;
		}
		"buckets" | "policies" => {
			public(tx, "buckets", id, &mut fields).await?;
			public(tx, "policies", id, &mut fields).await?;
		}
		"sources" => public(tx, "sources", id, &mut fields).await?,
		"sites" => public(tx, "sites", id, &mut fields).await?,
		"settings" => public(tx, "settings", context.installation, &mut fields).await?,
		"bindings" => {
			// One management action can demote the former read primary as well.
			for row in tx
				.query(
					"SELECT id FROM bucket_source WHERE bucket_id=$1 AND NOT configuration_blocked ORDER BY id",
					&[&id],
				)
				.await?
			{
				public(tx, "bindings", row.get(0), &mut fields).await?;
			}
		}
		_ => return Err(StateError::Peer("CONFIG_ENTITY_UNKNOWN")),
	}
	let mut changed = Vec::new();
	for field in fields {
		let identity = format!("{}:{}:{}", field.kind, field.id, field.name);
		let baseline = tx
			.query_opt(
				"SELECT semantic_hash::bytea FROM config_capture_baseline WHERE entity_type=$1 AND entity_id=$2 AND field_path=$3",
				&[&field.kind, &field.id, &field.name],
			)
			.await?;
		if baseline.is_some_and(|r| r.get::<_, Vec<u8>>(0) == field.hash) {
			continue;
		}
		let row = tx
			.query_opt(
				"SELECT revision::bigint,payload_hash::bytea FROM local_projection_fact WHERE kind='config' AND identity=$1 FOR UPDATE",
				&[&identity],
			)
			.await?;
		let revision = row.map(|r| r.get::<_, i64>(0)).unwrap_or(0).checked_add(1).ok_or(StateError::Conflict)?;
		changed.push((field, identity, revision));
	}
	if changed.len() > 64 {
		return Err(StateError::Peer("ACTION_GROUP_LIMIT"));
	}
	if changed.is_empty() {
		return Ok(());
	}
	let count = changed.len() as u32;
	let clock = super::clock::next(context.site, action, None).map_err(|_| StateError::Conflict)?;
	let control = super::control::next(tx, context).await?;
	let mut group_bytes = 0usize;
	for (index, (field, identity, revision)) in changed.into_iter().enumerate() {
		tx.execute("INSERT INTO local_projection_fact(kind,identity,revision,payload_hash,clock) VALUES('config',$1,$2,$3,ROW($4::bigint,$5::bigint,$6,$7)::action_clock) ON CONFLICT(kind,identity) DO UPDATE SET revision=excluded.revision,payload_hash=excluded.payload_hash,clock=excluded.clock",&[&identity,&revision,&field.hash,&clock.utc_ms,&(clock.logical_counter as i64),&context.site,&action]).await?;
		super::control::set_baseline(tx, field.kind, field.id, &field.name, &field.hash).await?;
		let mutation = ConfigMutation {
			action_id: action.as_bytes().to_vec(),
			entity_type: field.kind.into(),
			entity_id: field.id.as_bytes().to_vec(),
			field_path: field.name,
			clock: Some(clock.clone()),
			deleted: false,
			value: Some(field.value),
			action_group_index: index as u32,
			action_group_count: count,
			entity_generation: revision as u64,
			public_revision: vec![],
			control: Some(control.clone()),
		};
		apply_field(tx, context, keyring, &mutation).await?;
		if index + 1 == count as usize {
			super::control::advance(tx, &mutation).await?;
		}
		let payload = EventPayload {
			record: Some(Record::ConfigMutation(mutation)),
		};
		group_bytes = group_bytes.checked_add(payload.encoded_len()).ok_or(StateError::Peer("GROUP_BYTES_LIMIT"))?;
		if group_bytes > super::wire::MAX_MESSAGE {
			return Err(StateError::Peer("GROUP_BYTES_LIMIT"));
		}
		journal::append(tx, context, Uuid::new_v4(), action, "config_mutation", &payload, &clock, Some(action)).await?;
	}
	if matches!(kind, "buckets" | "policies") {
		super::projection_revision::policy(tx, id, true).await?;
	}
	Ok(())
}

pub(crate) fn clock_tuple(clock: &Clock) -> Result<(i64, i64, Uuid, Uuid)> {
	Ok((
		clock.utc_ms,
		i64::try_from(clock.logical_counter).map_err(|_| StateError::Peer("CLOCK_COUNTER"))?,
		super::wire::uuid(&clock.site_id).map_err(|_| StateError::Peer("CLOCK_SITE"))?,
		super::wire::uuid(&clock.action_id).map_err(|_| StateError::Peer("CLOCK_ACTION"))?,
	))
}

pub(crate) async fn apply_field(tx: &Transaction<'_>, context: journal::Context, keyring: &KeyRing, value: &ConfigMutation) -> Result<(String, Uuid)> {
	if value.entity_type == "buckets"
		&& value.field_path == "policy_revision"
		&& let Some(WireValue::ValidatedJson(bytes)) = &value.value
	{
		let revision: Uuid = serde_json::from_slice(bytes).map_err(|_| StateError::Peer("CONFIG_FIELD_TYPE"))?;
		let bucket = super::wire::uuid(&value.entity_id).map_err(|_| StateError::Peer("CONFIG_ID"))?;
		tx.execute(
			"INSERT INTO policy_revision_seen(bucket_id,revision) VALUES($1,$2) ON CONFLICT DO NOTHING",
			&[&bucket, &revision],
		)
		.await?;
	}
	let selected;
	let v2 = value.control.is_some();
	let value = if v2 {
		selected = super::control::selected(tx, value).await?;
		&selected
	} else {
		value
	};
	if value.deleted || !value.public_revision.is_empty() || value.entity_generation == 0 || value.entity_generation > i64::MAX as u64 {
		return Err(StateError::Peer("CONFIG_CONTRACT"));
	}
	let id = super::wire::uuid(&value.entity_id).map_err(|_| StateError::Peer("CONFIG_ID"))?;
	let kind = value.entity_type.as_str();
	let field = value.field_path.as_str();
	let special = matches!(
		(kind, field),
		("users", "password") | ("secrets", "cipher") | ("keys", "grants" | "client_binding") | ("principals", "grants")
	);
	if !special && !schema(kind).is_some_and(|s| s.allowed(field)) {
		return Err(StateError::Peer("CONFIG_FIELD_UNKNOWN"));
	}
	let bytes = match value.value.as_ref().ok_or(StateError::Peer("CONFIG_VALUE_MISSING"))? {
		WireValue::SensitiveValue(cipher) => {
			if !matches!((kind, field), ("users", "password") | ("secrets", "cipher")) {
				return Err(StateError::Peer("CIPHER_FIELD_INVALID"));
			}
			if kind == "users" && (cipher.owner_id != id.as_bytes() || cipher.purpose != "peer_local_password")
				|| kind == "secrets" && cipher.secret_id != id.as_bytes()
			{
				return Err(StateError::Peer("CIPHER_CONTEXT_INVALID"));
			}
			json!({"cipher":base64::Engine::encode(&base64::engine::general_purpose::STANDARD,cipher.encode_to_vec())})
		}
		WireValue::ValidatedJson(bytes) => {
			if matches!((kind, field), ("users", "password") | ("secrets", "cipher")) {
				return Err(StateError::Peer("PLAINTEXT_CREDENTIAL_FORBIDDEN"));
			}
			let value: Value = serde_json::from_slice(bytes).map_err(|_| StateError::Peer("CONFIG_JSON_INVALID"))?;
			if !special && !schema(kind).is_some_and(|s| s.valid(field, &value)) {
				return Err(StateError::Peer("CONFIG_FIELD_TYPE"));
			}
			if special && !super::config_schema::bounded_json(&value, 8192) {
				return Err(StateError::Peer("CONFIG_JSON_LIMIT"));
			}
			value
		}
	};
	let clock = value.clock.as_ref().ok_or(StateError::Peer("CLOCK_MISSING"))?;
	let (utc, counter, site, action) = clock_tuple(clock)?;
	let old=tx.query_opt("SELECT value,(clock).utc_ms,(clock).logical_counter,(clock).site_id,(clock).action_id,desired_revision::bigint FROM config_register WHERE entity_type=$1 AND entity_id=$2 AND field_path=$3 FOR UPDATE",&[&kind,&id,&field]).await?;
	if let Some(old) = old {
		let old_value = old.get::<_, Option<Value>>(0).unwrap_or(Value::Null);
		let old_clock = (old.get::<_, i64>(1), old.get::<_, i64>(2), old.get::<_, Uuid>(3), old.get::<_, Uuid>(4));
		let revision = old.get::<_, i64>(5) as u64;
		if !v2 && revision > value.entity_generation {
			return Ok((kind.into(), id));
		}
		if !v2 && revision == value.entity_generation && (old_clock != (utc, counter, site, action) || old_value != bytes) {
			return Err(StateError::Peer("CONFIG_REVISION_EQUIVOCATION"));
		}
		if !v2 && old_clock > (utc, counter, site, action) {
			return Ok((kind.into(), id));
		}
		if old_clock == (utc, counter, site, action) {
			if old_value != bytes {
				return Err(StateError::Peer("CONFIG_CLOCK_EQUIVOCATION"));
			}
			return Ok((kind.into(), id));
		}
	}
	if let Some(WireValue::SensitiveValue(cipher)) = value.value.as_ref() {
		let _checked = open(keyring, context.installation, cipher)?;
	}
	tx.execute("INSERT INTO config_register(entity_type,entity_id,field_path,value,clock,origin_site,desired_revision) VALUES($1,$2,$3,$4,ROW($5::bigint,$6::bigint,$7,$8)::action_clock,$7,$9) ON CONFLICT(entity_type,entity_id,field_path) DO UPDATE SET value=excluded.value,clock=excluded.clock,origin_site=excluded.origin_site,desired_revision=excluded.desired_revision",&[&kind,&id,&field,&bytes,&utc,&counter,&site,&action,&i64::try_from(value.entity_generation).map_err(|_|StateError::Peer("FACT_REVISION"))?]).await?;
	Ok((kind.into(), id))
}
