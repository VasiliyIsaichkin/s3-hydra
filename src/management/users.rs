use super::{ApiError, Result, resources, validation as v};
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use uuid::Uuid;
pub async fn change(
	tx: &tokio_postgres::Transaction<'_>,
	method: &str,
	id: Uuid,
	segments: &[&str],
	body: &Value,
	old: Option<&Value>,
	hash: Option<&SecretString>,
) -> Result<(u16, Value)> {
	if segments.last() == Some(&"password") && method == "POST" {
		if segments.first() == Some(&"users") {
			v::fields(body, &["newPassword"], &["newPassword"])?;
		}
		tx.execute(
			"UPDATE local_credential SET password_hash=$2 WHERE user_id=$1",
			&[&id, &hash.ok_or(ApiError::invalid())?.expose_secret()],
		)
		.await?;
		tx.execute(
			"UPDATE ui_user SET auth_generation=auth_generation+1,public_revision=$2 WHERE id=$1",
			&[&id, &Uuid::new_v4()],
		)
		.await?;
		return Ok((204, Value::Null));
	}
	if method == "POST" && old.is_none() {
		v::fields(
			body,
			&["login", "displayName", "role", "enabled", "password"],
			&["login", "displayName", "role", "password"],
		)?;
		let login = v::string(body, "login", 1, 128)?.to_lowercase();
		let name = v::string(body, "displayName", 1, 200)?;
		let role = v::role(body)?;
		if tx.query_opt("SELECT id FROM ui_user WHERE normalized_login=$1", &[&login]).await?.is_some() {
			return Err(ApiError::new(409, "InvalidRequest"));
		}
		tx.execute(
			"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,$2,$3,$4,$5)",
			&[
				&id,
				&login,
				&name,
				&role,
				&if v::boolean(body, "enabled", true)? { "active" } else { "blocked" },
			],
		)
		.await?;
		tx.execute(
			"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
			&[&id, &hash.ok_or(ApiError::invalid())?.expose_secret()],
		)
		.await?;
	} else if method == "PATCH" && old.is_some() {
		v::fields(body, &["login", "displayName", "role", "enabled"], &[])?;
		if body.as_object().is_none_or(|v| v.is_empty()) {
			return Err(ApiError::invalid());
		}
		let mut new = old.ok_or(ApiError::invalid())?.clone();
		for (k, value) in body.as_object().ok_or(ApiError::invalid())? {
			new[k] = value.clone();
		}
		let role = v::role(&new)?;
		let enabled = v::boolean(&new, "enabled", true)?;
		if !enabled || role != "full_access" {
			let count: i64 = tx
				.query_one(
					"SELECT count(*) FROM ui_user WHERE id<>$1 AND role='full_access' AND state='active' AND NOT deleted",
					&[&id],
				)
				.await?
				.get(0);
			if count == 0 {
				return Err(ApiError::new(409, "LastAdministratorRequired"));
			}
		}
		let login = v::string(&new, "login", 1, 128)?.to_lowercase();
		if tx
			.query_opt("SELECT id FROM ui_user WHERE normalized_login=$1 AND id<>$2", &[&login, &id])
			.await?
			.is_some()
		{
			return Err(ApiError::new(409, "InvalidRequest"));
		}
		let name = v::string(&new, "displayName", 1, 200)?;
		tx.execute(
			"UPDATE ui_user SET normalized_login=$2,display_name=$3,role=$4,state=$5,public_revision=$6,auth_generation=auth_generation+1 WHERE id=$1",
			&[&id, &login, &name, &role, &if enabled { "active" } else { "blocked" }, &Uuid::new_v4()],
		)
		.await?;
	} else {
		return Err(ApiError::new(404, "NotFound"));
	}
	Ok((if old.is_none() { 201 } else { 200 }, resources::get(tx, "users", id).await?))
}
