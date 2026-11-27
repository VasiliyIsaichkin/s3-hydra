use super::{ApiError, Management, Result, resources, validation as v};
use crate::security::{Envelope, SecretContext, random_token};
use secrecy::{ExposeSecret, SecretString};
use serde_json::{Value, json};
use tokio_postgres::Transaction;
use uuid::Uuid;
pub async fn change(state: &Management, tx: &Transaction<'_>, kind: &str, method: &str, id: Uuid, body: &Value, old: Option<&Value>) -> Result<(u16, Value)> {
	if method == "POST" && old.is_none() {
		return create(state, tx, kind, id, body).await;
	}
	let old = old.ok_or(ApiError::new(404, "NotFound"))?;
	if method == "DELETE" {
		v::fields(body, &[], &[])?;
		if kind == "credentials" {
			if tx.query_one("SELECT EXISTS(SELECT 1 FROM source_connection WHERE credential_id=$1) OR EXISTS(SELECT 1 FROM credential_apply WHERE credential_id=$1 AND state='pending')",&[&id]).await?.get::<_,bool>(0){return Err(ApiError::new(409,"ResourceBusy"));}
			tx.execute(
				"UPDATE key_material SET revoked_at=clock_timestamp() WHERE id=(SELECT key_material_id FROM backend_credential WHERE profile_id=$1)",
				&[&id],
			)
			.await?;
			tx.execute(
				"UPDATE backend_credential SET deleted=true,public_revision=$2 WHERE profile_id=$1",
				&[&id, &Uuid::new_v4()],
			)
			.await?;
		} else {
			tx.execute(
				"UPDATE key_material SET revoked_at=COALESCE(revoked_at,clock_timestamp()),public_revision=$2 WHERE id=$1",
				&[&id, &Uuid::new_v4()],
			)
			.await?;
		}
		return Ok((204, Value::Null));
	}
	if method != "PATCH" || body.as_object().is_none_or(|o| o.is_empty()) {
		return Err(ApiError::invalid());
	}
	let name = body.get("name").unwrap_or(&old["name"]).as_str().ok_or(ApiError::invalid())?;
	v::text(name, 1, 200)?;
	if kind == "keys" {
		v::fields(body, &["name", "grants", "expiresAt"], &[])?;
		if let Some(expiry) = body.get("expiresAt") {
			let time = if expiry.is_null() {
				None
			} else {
				let s = expiry.as_str().ok_or(ApiError::invalid())?;
				if !s.ends_with('Z') || s.len() > 40 {
					return Err(ApiError::invalid());
				}
				Some(s)
			};
			tx.execute("UPDATE key_material SET expires_at=$2::text::timestamptz WHERE id=$1", &[&id, &time])
				.await
				.map_err(|_| ApiError::invalid())?;
		}
		tx.execute(
			"UPDATE key_material SET label=$2,public_revision=$3,generation=generation+1 WHERE id=$1",
			&[&id, &name, &Uuid::new_v4()],
		)
		.await?;
		if let Some(grants) = body.get("grants") {
			resources::set_grants(tx, "keys", id, grants).await?;
		}
		return Ok((200, resources::get(tx, "keys", id).await?));
	}
	v::fields(body, &["name", "keyPair", "clientPrincipalId"], &[])?;
	let material: Uuid = tx
		.query_one("SELECT key_material_id FROM backend_credential WHERE profile_id=$1 FOR UPDATE", &[&id])
		.await?
		.get(0);
	if let Some(pair) = body.get("keyPair") {
		v::fields(pair, &["accessKeyId", "secretAccessKey"], &["accessKeyId", "secretAccessKey"])?;
		let access = v::string(pair, "accessKeyId", 1, 128)?;
		collision(tx, access, Some(material)).await?;
		let secret = SecretString::from(v::string(pair, "secretAccessKey", 1, 4096)?);
		let row = tx.query_one("SELECT encrypted_secret_id FROM key_material WHERE id=$1", &[&material]).await?;
		let secret_id: Uuid = row.get(0);
		let envelope = state.keyring.encrypt(&context(state, secret_id, material, "provider_key"), &secret)?;
		tx.execute(
			"UPDATE encrypted_secret SET key_id=$2,nonce=$3,ciphertext=$4,generation=generation+1 WHERE id=$1",
			&[&secret_id, &envelope.key_id, &envelope.nonce, &envelope.ciphertext],
		)
		.await?;
		tx.execute(
			"UPDATE key_material SET access_key_id=$2,generation=generation+1 WHERE id=$1",
			&[&material, &access],
		)
		.await?;
	}
	if let Some(principal) = body.get("clientPrincipalId") {
		bind(tx, material, principal).await?;
	}
	let pending: bool = tx
		.query_one("SELECT EXISTS(SELECT 1 FROM source_connection WHERE credential_id=$1)", &[&id])
		.await?
		.get(0);
	tx.execute("UPDATE backend_credential SET label=$2,generation=generation+1,public_revision=$3,apply_state=$4,applied_generation=CASE WHEN $4='applied' THEN generation+1 ELSE applied_generation END WHERE profile_id=$1",&[&id,&name,&Uuid::new_v4(),&if pending{"pending"}else{"applied"}]).await?;
	let operation = Uuid::new_v4();
	tx.execute(
		"INSERT INTO credential_apply(id,credential_id,state,target_generation) SELECT $1,$2,$3,generation FROM backend_credential WHERE profile_id=$2",
		&[&operation, &id, &if pending { "pending" } else { "succeeded" }],
	)
	.await?;
	tx.execute("INSERT INTO credential_apply_target(apply_id,source_id,config_generation) SELECT $1,id,config_generation FROM source_connection WHERE credential_id=$2 AND NOT deleted", &[&operation,&id]).await?;
	Ok((202, operation_dto(tx, operation).await?))
}
async fn create(state: &Management, tx: &Transaction<'_>, kind: &str, id: Uuid, body: &Value) -> Result<(u16, Value)> {
	let own = kind == "keys";
	v::fields(
		body,
		if own {
			&["principalId", "name", "grants"]
		} else {
			&["name", "keyPair", "clientPrincipalId"]
		},
		if own { &["principalId", "name", "grants"] } else { &["name", "keyPair"] },
	)?;
	let name = v::string(body, "name", 1, 200)?;
	let material = if own { id } else { Uuid::new_v4() };
	let (access, secret) = if own {
		v::grants(&body["grants"], 1)?;
		(format!("HYDRA{}", Uuid::new_v4().simple()), random_token()?)
	} else {
		let pair = &body["keyPair"];
		v::fields(pair, &["accessKeyId", "secretAccessKey"], &["accessKeyId", "secretAccessKey"])?;
		(
			v::string(pair, "accessKeyId", 1, 128)?.to_owned(),
			SecretString::from(v::string(pair, "secretAccessKey", 1, 4096)?),
		)
	};
	collision(tx, &access, None).await?;
	let secret_id = Uuid::new_v4();
	let purpose = if own { "own_key" } else { "provider_key" };
	let encrypted = state.keyring.encrypt(&context(state, secret_id, material, purpose), &secret)?;
	tx.execute(
		"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext) VALUES($1,$2,$3,'credential_aead_v1',$4,$5,$6)",
		&[&secret_id, &purpose, &material, &encrypted.key_id, &encrypted.nonce, &encrypted.ciphertext],
	)
	.await?;
	tx.execute(
		"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind,label) VALUES($1,$2,$3,$4,$5)",
		&[&material, &access, &secret_id, &if own { "own" } else { "provider" }, &name],
	)
	.await?;
	if own {
		bind(tx, material, &body["principalId"]).await?;
		resources::set_grants(tx, "keys", material, &body["grants"]).await?;
		Ok((
			201,
			json!({"key":resources::get(tx,"keys",id).await?,"sensitive":{"keyId":id,"accessKeyId":access,"secretAccessKey":secret.expose_secret()}}),
		))
	} else {
		tx.execute(
			"INSERT INTO backend_credential(profile_id,key_material_id,label) VALUES($1,$2,$3)",
			&[&id, &material, &name],
		)
		.await?;
		bind(tx, material, &body["clientPrincipalId"]).await?;
		Ok((201, resources::get(tx, "credentials", id).await?))
	}
}
async fn collision(tx: &Transaction<'_>, access: &str, except: Option<Uuid>) -> Result<()> {
	if tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM key_material WHERE access_key_id=$1 AND ($2::uuid IS NULL OR id<>$2))",
			&[&access, &except],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(ApiError::new(409, "KeyIdConflict"));
	}
	Ok(())
}
async fn bind(tx: &Transaction<'_>, material: Uuid, principal: &Value) -> Result<()> {
	if principal.is_null() {
		tx.execute("DELETE FROM client_key_binding WHERE key_material_id=$1", &[&material]).await?;
		return Ok(());
	}
	let id = Uuid::parse_str(principal.as_str().ok_or(ApiError::invalid())?).map_err(|_| ApiError::invalid())?;
	if !tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM s3_principal WHERE id=$1 AND state='active' AND NOT deleted)",
			&[&id],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(ApiError::invalid());
	}
	tx.execute(
		"INSERT INTO client_key_binding(key_material_id,principal_id) VALUES($1,$2) ON CONFLICT(key_material_id) DO UPDATE SET principal_id=$2,enabled=true",
		&[&material, &id],
	)
	.await?;
	Ok(())
}
fn context(state: &Management, id: Uuid, owner: Uuid, purpose: &str) -> SecretContext {
	SecretContext {
		installation: state.installation,
		id,
		owner,
		purpose: purpose.into(),
	}
}

pub(super) async fn reveal_for_operator(state: &Management, tx: &Transaction<'_>, headers: &axum::http::HeaderMap, kind: &str, id: Uuid) -> Result<Value> {
	let (revision, from) = if kind == "keys" {
		(
			"k.public_revision",
			"FROM key_material k JOIN client_key_binding b ON b.key_material_id=k.id
			 WHERE k.id=$1 AND k.kind='own' FOR SHARE OF k,b",
		)
	} else {
		(
			"b.public_revision",
			"FROM backend_credential b JOIN key_material k ON k.id=b.key_material_id
			 WHERE b.profile_id=$1 AND NOT b.deleted FOR SHARE OF b,k",
		)
	};
	let row = tx
		.query_opt(
			&format!("SELECT {revision},NOT k.deleted AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at>clock_timestamp()) {from}"),
			&[&id],
		)
		.await?
		.ok_or(ApiError::new(404, "NotFound"))?;
	v::etag(headers, &json!(row.get::<_, Uuid>(0)))?;
	if !row.get::<_, bool>(1) {
		return Err(ApiError::new(409, "KeyInactive").reason("Ключ отозван или срок его действия истёк".into()));
	}
	reveal(state, tx, kind, id).await
}

pub async fn reveal(state: &Management, tx: &Transaction<'_>, kind: &str, id: Uuid) -> Result<Value> {
	let material = if kind == "keys" {
		id
	} else {
		tx.query_one("SELECT key_material_id FROM backend_credential WHERE profile_id=$1 FOR SHARE", &[&id])
			.await?
			.get(0)
	};
	let row=tx.query_one("SELECT k.access_key_id,k.generation,s.id,s.owner_id,s.purpose,s.key_id,s.nonce,s.ciphertext,s.algorithm,s.schema_version,k.kind FROM key_material k JOIN encrypted_secret s ON s.id=k.encrypted_secret_id WHERE k.id=$1",&[&material]).await?;
	let purpose = match row.get::<_, String>(10).as_str() {
		"own" => "own_key",
		"provider" => "provider_key",
		_ => return Err(ApiError::new(503, "MasterKeyUnavailable")),
	};
	if row.get::<_, String>(8) != "credential_aead_v1" || row.get::<_, i32>(9) != 1 || row.get::<_, Uuid>(3) != material || row.get::<_, String>(4) != purpose {
		return Err(ApiError::new(503, "MasterKeyUnavailable"));
	}
	let secret = state.keyring.decrypt(
		&context(state, row.get(2), material, purpose),
		&Envelope {
			key_id: row.get(5),
			nonce: row.get(6),
			ciphertext: row.get(7),
		},
	)?;
	let mut value = json!({"accessKeyId":row.get::<_,String>(0),"secretAccessKey":secret.expose_secret()});
	if kind == "keys" {
		value["keyId"] = json!(id);
	} else {
		value["credentialId"] = json!(id);
		value["generation"] = json!(
			tx.query_one("SELECT generation::text FROM backend_credential WHERE profile_id=$1", &[&id])
				.await?
				.get::<_, String>(0)
		);
	}
	Ok(value)
}
pub async fn operation_dto<C: tokio_postgres::GenericClient + Sync>(client: &C, id: Uuid) -> Result<Value> {
	super::operations::get(client, id).await
}
/// Backend-independent authorization seam for P05. Unknown IDs never reach a provider.
pub async fn authorize(state: &Management, access: &str, bucket: Uuid, operation: &str) -> Result<SecretString> {
	authorize_with_pool(state, &state.pool, access, bucket, operation).await
}
pub async fn authorize_with_pool(state: &Management, pool: &crate::state::database::Pool, access: &str, bucket: Uuid, operation: &str) -> Result<SecretString> {
	Ok(authorize_identity_with_pool(state, pool, access, bucket, operation).await?.1)
}

pub async fn authorize_identity_with_pool(
	state: &Management,
	pool: &crate::state::database::Pool,
	access: &str,
	bucket: Uuid,
	operation: &str,
) -> Result<(Uuid, SecretString)> {
	let mut client = pool.get().await.map_err(|_| ApiError::unavailable())?;
	let tx = client.transaction().await?;
	let material: Uuid = tx
		.query_opt("SELECT id FROM key_material WHERE access_key_id=$1 AND NOT deleted", &[&access])
		.await?
		.ok_or(ApiError::new(403, "Forbidden"))?
		.get(0);
	authorize_material(&tx, material, bucket, operation).await?;
	let value = reveal(state, &tx, "keys", material).await?;
	Ok((material, SecretString::from(value["secretAccessKey"].as_str().ok_or(ApiError::unavailable())?)))
}

/// Used again at the publication boundary. Locks cover the short decision only,
/// never receipt of a request body or native network I/O.
pub async fn authorize_material(tx: &Transaction<'_>, material: Uuid, bucket: Uuid, operation: &str) -> Result<()> {
	if !v::OPERATIONS.contains(&operation) {
		return Err(ApiError::new(403, "Forbidden"));
	}
	let row = tx
		.query_opt(
			r#"SELECT k.kind,b.principal_id FROM key_material k
		JOIN client_key_binding b ON b.key_material_id=k.id JOIN s3_principal p ON p.id=b.principal_id CROSS JOIN auth_settings a
		WHERE k.id=$1 AND NOT k.deleted AND b.enabled AND p.state='active' AND NOT p.deleted AND k.revoked_at IS NULL
		AND (k.expires_at IS NULL OR k.expires_at>clock_timestamp()) AND (a.client_auth_mode='both'
		OR a.client_auth_mode='own_only' AND k.kind='own' OR a.client_auth_mode='provider_only' AND k.kind='provider')
		FOR SHARE OF k,b,p,a"#,
			&[&material],
		)
		.await?
		.ok_or(ApiError::new(403, "Forbidden"))?;
	let principal: Uuid = row.get(1);
	let principal_grants = resources::get_grants(tx, "principals", principal).await?;
	if !allows(&principal_grants, bucket, operation)
		|| row.get::<_, String>(0) == "own" && !allows(&resources::get_grants(tx, "keys", material).await?, bucket, operation)
	{
		return Err(ApiError::new(403, "Forbidden"));
	}
	Ok(())
}
fn allows(grants: &Value, bucket: Uuid, operation: &str) -> bool {
	grants.as_array().is_some_and(|list| {
		list.iter().any(|g| {
			g["bucketId"] == bucket.to_string()
				&& if g["mode"] == "simple" {
					g["access"] == "read_write" || ["list_bucket", "get_object", "head_object", "list_versions", "get_version"].contains(&operation)
				} else {
					g["operations"].as_array().is_some_and(|ops| ops.iter().any(|op| op == operation))
				}
		})
	})
}
/// One bounded batch, generation CAS; callers retain old key IDs until all external
/// snapshots/sites/idempotency retention are separately proven safe.
pub async fn rewrap_batch(state: &Management) -> Result<usize> {
	if !state.is_writer() {
		return Err(ApiError::new(503, "StandbyReadOnly"));
	}
	let mut client = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
	let rows = client
		.query(
			"SELECT id,owner_id,purpose,key_id,nonce,ciphertext,generation,algorithm,schema_version FROM encrypted_secret WHERE key_id<>$1 ORDER BY id LIMIT 50",
			&[&state.keyring.active],
		)
		.await?;
	let mut changed = 0;
	for row in rows {
		if row.get::<_, String>(7) != "credential_aead_v1" || row.get::<_, i32>(8) != 1 {
			return Err(ApiError::new(503, "MasterKeyUnavailable"));
		}
		let id: Uuid = row.get(0);
		let ctx = context(state, id, row.get(1), &row.get::<_, String>(2));
		let secret = state.keyring.decrypt(
			&ctx,
			&Envelope {
				key_id: row.get(3),
				nonce: row.get(4),
				ciphertext: row.get(5),
			},
		)?;
		let new = state.keyring.encrypt(&ctx, &secret)?;
		let tx = client.transaction().await?;
		let applied = tx
			.execute(
				"UPDATE encrypted_secret SET key_id=$2,nonce=$3,ciphertext=$4,generation=generation+1 WHERE id=$1 AND generation=$5",
				&[&id, &new.key_id, &new.nonce, &new.ciphertext, &row.get::<_, i64>(6)],
			)
			.await? as usize;
		if applied == 1 {
			crate::replication::config::capture(&tx, &state.keyring, "keys", ctx.owner, Uuid::new_v4()).await?;
		}
		crate::state::commit(tx).await?;
		changed += applied;
	}
	Ok(changed)
}
