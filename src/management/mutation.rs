use super::{ApiError, Management, Result, audit, auth, idempotency, resources, validation as v};
use axum::{http::HeaderMap, response::Response};
use secrecy::SecretString;
use serde_json::{Value, json};
use uuid::Uuid;
pub async fn mutate(state: &std::sync::Arc<Management>, headers: &HeaderMap, method: &str, path: &str, body: Value) -> Result<Response> {
	let idem = idempotency::key(headers)?;
	let segments: Vec<_> = path.trim_start_matches("/api/v1/").split('/').collect();
	let valid = match segments.as_slice() {
		["sites", _, "primary"] => method == "POST",
		["uploads", _, "handoff"] => method == "POST",
		["buckets", _, "policy"] => method == "PATCH",
		["users" | "principals" | "keys" | "credentials" | "sources" | "buckets" | "sites"] => method == "POST",
		["users", _] => method == "PATCH",
		["sites", _] => method == "PATCH",
		["principals" | "keys" | "credentials" | "sources" | "buckets", _] => ["PATCH", "DELETE"].contains(&method),
		["users", _, "password"] | ["keys" | "credentials", _, "reveal"] | ["auth", "password"] => method == "POST",
		["settings"] => method == "PATCH",
		_ => false,
	};
	if !valid {
		return Err(ApiError::new(404, "NotFound"));
	}
	let is_password =
		matches!(segments.as_slice(), ["auth", "password"] | ["users", _, "password"]) || matches!(segments.as_slice(), ["users"]) && method == "POST";
	let scope = format!("{method} {path}");
	let canonical = idempotency::canonical(state.installation, &scope, headers, &body)?;
	if segments == ["auth", "password"] {
		v::fields(&body, &["oldPassword", "newPassword"], &["oldPassword", "newPassword"])?;
		let mut client = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
		let tx = client.transaction().await?;
		audit::guard(&tx).await?;
		let current = auth::session(&*tx, headers).await?;
		if !current.full {
			return Err(ApiError::new(403, "Forbidden"));
		}
		auth::check_csrf(&current, headers)?;
		idempotency::expire(&tx, current.user, &scope, idem).await?;
		// A committed password change invalidates oldPassword and its session.
		// A newly authorized session may recover that result without rehashing.
		if let Some(row) = tx
			.query_opt(
				"SELECT request_hash,digest_key_id,response,response_status FROM management_idempotency WHERE actor_id=$1 AND endpoint_scope=$2 AND idempotency_key=$3",
				&[&current.user, &scope, &idem.to_string()],
			)
			.await?
		{
			let digest = state.keyring.request_digest(row.get(1), &canonical)?;
			if row.get::<_, Vec<u8>>(0) != digest {
				return Err(ApiError::new(409, "IdempotencyConflict"));
			}
			return Ok(auth::response(row.get::<_, i32>(3) as u16, row.get(2)));
		}
		let old: String = tx
			.query_one("SELECT password_hash FROM local_credential WHERE user_id=$1", &[&current.user])
			.await?
			.get(0);
		tx.rollback().await?;
		drop(client);
		if !state
			.passwords
			.verify(SecretString::from(v::string(&body, "oldPassword", 1, 1024)?), SecretString::from(old))
			.await
			.map_err(|_| ApiError::unavailable())?
		{
			return Err(ApiError::new(401, "Unauthorized"));
		}
	}
	let hash = if is_password {
		let key = if segments == ["users"] { "password" } else { "newPassword" };
		Some(
			state
				.passwords
				.hash(SecretString::from(v::string(&body, key, 12, 1024)?))
				.await
				.map_err(|_| ApiError::unavailable())?,
		)
	} else {
		None
	};
	let mut client = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
	let tx = client.transaction().await?;
	// ponytail: global management lock; split by entity only after measured contention.
	// One installation-wide management lock serializes last-admin, namespace collision,
	// authorization generation and idempotency. No hashing or network I/O under it.
	audit::guard(&tx).await?;
	let current = auth::session(&*tx, headers).await?;
	if !current.full {
		return Err(ApiError::new(403, "Forbidden"));
	}
	auth::check_csrf(&current, headers)?;
	idempotency::expire(&tx, current.user, &scope, idem).await?;
	let existing=tx.query_opt("SELECT request_hash,digest_key_id,response,response_status,result_ref FROM management_idempotency WHERE actor_id=$1 AND endpoint_scope=$2 AND idempotency_key=$3",&[&current.user,&scope,&idem.to_string()]).await?;
	let reveal = segments.last() == Some(&"reveal");
	if let Some(ref row) = existing {
		let key: Uuid = row.get(1);
		let digest = state.keyring.request_digest(key, &canonical)?;
		if row.get::<_, Vec<u8>>(0) != digest {
			return Err(ApiError::new(409, "IdempotencyConflict"));
		}
		if !reveal {
			let status: i32 = row.get(3);
			let result: Value = row.get(2);
			if status == 202 {
				return auth::accepted(result);
			}
			let mut response = auth::response(if segments == ["keys"] && method == "POST" { 200 } else { status as u16 }, result);
			if status == 201 {
				let resource: Uuid = row.get(4);
				let location = format!("/api/v1/{}/{resource}", segments[0]);
				response
					.headers_mut()
					.insert("location", location.parse().map_err(|_| ApiError::unavailable())?);
			}
			return Ok(response);
		}
	}
	let mut id = Uuid::new_v4();
	let mut kind = if matches!(segments.as_slice(), ["buckets", _, "policy"]) {
		"policies"
	} else {
		segments.first().copied().unwrap_or("")
	};
	if let Some(raw) = segments.get(1)
		&& kind != "auth"
	{
		id = Uuid::parse_str(raw).map_err(|_| ApiError::invalid())?;
	}
	if kind == "auth" {
		kind = "users";
		id = current.user;
	}
	let old = if reveal {
		None
	} else if kind == "sites" && segments.len() > 1 {
		Some(super::status::site(&*tx, id, state.recovery.site).await?)
	} else if kind == "policies" {
		Some(super::policies::get(&*tx, id).await?)
	} else if segments.len() > 1 {
		Some(resources::get(&*tx, kind, id).await?)
	} else if kind == "settings" {
		Some(resources::settings(&*tx).await?)
	} else {
		None
	};
	if let Some(ref old) = old {
		v::etag(headers, &old["revision"])?;
	}
	let (status, mut result) = if reveal {
		v::fields(&body, &["reason"], &["reason"])?;
		v::string(&body, "reason", 1, 1024)?;
		if method != "POST" || !["keys", "credentials"].contains(&kind) {
			return Err(ApiError::new(404, "NotFound"));
		}
		(200, super::keys::reveal_for_operator(state, &tx, headers, kind, id).await?)
	} else {
		match kind {
			"uploads" => super::uploads::change(&tx, id, &body).await?,
			"sites" if segments.len() < 3 => super::sites::change(state, &tx, method, id, &body).await?,
			"sites" => {
				v::fields(&body, &["reason"], &["reason"])?;
				v::string(&body, "reason", 1, 1024)?;
				let context = crate::replication::journal::context(&tx).await?.ok_or(ApiError::new(409, "PeerModeRequired"))?;
				let action = Uuid::new_v4();
				let clock = crate::replication::clock::next(context.site, action, None)?;
				let change = crate::replication::PrimaryChange {
					action_id: action.as_bytes().to_vec(),
					primary_site_id: id.as_bytes().to_vec(),
					clock: Some(clock.clone()),
				};
				crate::replication::primary::apply(&tx, &change).await.map_err(|error| match error {
					crate::state::StateError::Peer("PRIMARY_ROSTER") => ApiError::new(409, "PeerNotConfigured"),
					other => other.into(),
				})?;
				let payload = crate::replication::EventPayload {
					record: Some(crate::replication::event_payload::Record::PrimaryChange(change)),
				};
				crate::replication::journal::append(&tx, context, action, action, "primary_change", &payload, &clock, None).await?;
				tx.execute(
					"INSERT INTO source_operation(id,kind,state,report) VALUES($1,'site_primary','succeeded',$2)",
					&[&action, &json!({"cleanup":"clean","primarySiteId":id})],
				)
				.await?;
				(202, super::sources::operation(&*tx, action).await?)
			}
			"policies" => super::policies::change(state, &tx, id, &body, old.as_ref().ok_or(ApiError::invalid())?).await?,
			"sources" | "buckets" => super::sources::change(state, &tx, kind, method, id, &body, old.as_ref()).await?,
			"users" => super::users::change(&tx, method, id, &segments, &body, old.as_ref(), hash.as_ref()).await?,
			"principals" => principal(&tx, method, id, &body, old.as_ref()).await?,
			"keys" | "credentials" => super::keys::change(state, &tx, kind, method, id, &body, old.as_ref()).await?,
			"settings" => {
				if method != "PATCH" {
					return Err(ApiError::new(404, "NotFound"));
				}
				v::fields(&body, &["clientAuthMode"], &["clientAuthMode"])?;
				let mode = v::string(&body, "clientAuthMode", 1, 20)?;
				if !["own_only", "provider_only", "both"].contains(&mode) {
					return Err(ApiError::invalid());
				}
				tx.execute("UPDATE auth_settings SET client_auth_mode=$1,public_revision=$2", &[&mode, &id])
					.await?;
				(200, resources::settings(&*tx).await?)
			}
			_ => return Err(ApiError::new(404, "NotFound")),
		}
	};
	let operation_id = if status == 202 { Some(idempotency::operation(&result)?) } else { None };
	let action = match segments.as_slice() {
		["auth", "password"] => "changeOwnPassword".into(),
		["users", _, "password"] => "resetUserPassword".into(),
		["sites", _, "primary"] => "assignPrimarySite".into(),
		_ => format!("{}_{}", kind, if reveal { "reveal" } else { method }),
	};
	let audit_reason = reveal.then_some("reveal_justification_supplied");
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result,operation_id,reason) VALUES($1,'ui_user',$2,$3,$4,$5,$6,$7)",
		&[
			&Uuid::new_v4(),
			&current.user,
			&action,
			&vec![id],
			&if status == 202 { "accepted" } else { "success" },
			&operation_id,
			&audit_reason,
		],
	)
	.await?;
	if !reveal && !matches!(kind, "sites" | "uploads") {
		crate::replication::config::capture(&tx, &state.keyring, kind, id, Uuid::new_v4()).await?;
		if kind == "policies" {
			let now = super::policies::get(&*tx, id).await?;
			let native_changed = old.as_ref().is_some_and(|old| {
				old["desired"]["versioningMode"] != now["desired"]["versioningMode"] || old["desired"]["nativeSettings"] != now["desired"]["nativeSettings"]
			});
			if native_changed && let Some(context) = state.peer_context {
				let has_sources: bool = tx
					.query_one("SELECT EXISTS(SELECT 1 FROM bucket_source WHERE bucket_id=$1 AND desired_enabled)", &[&id])
					.await?
					.get(0);
				if has_sources {
					crate::replication::policy_barrier::begin(&tx, context, id, v::id(&now, "revision")?)
						.await
						.map_err(|_| ApiError::new(409, "ResourceBusy"))?;
				}
			}
		}
		if kind == "buckets" && matches!(status, 200 | 201) {
			result = super::sources::get(&*tx, kind, id).await?;
		}
	}
	let safe = if reveal {
		json!({})
	} else if kind == "keys" && status == 201 {
		result["key"].clone()
	} else {
		result.clone()
	};
	if existing.is_none() {
		let digest = state.keyring.request_digest(state.keyring.active, &canonical)?;
		tx.execute("INSERT INTO management_idempotency(actor_id,endpoint_scope,idempotency_key,request_hash,result_ref,expires_at,digest_key_id,response,response_status) VALUES($1,$2,$3,$4,$5,clock_timestamp()+interval '24 hours',$6,$7,$8)",&[&current.user,&scope,&idem.to_string(),&digest,&id,&state.keyring.active,&safe,&(status as i32)]).await?;
	}
	if !reveal {
		tx.execute("UPDATE management_collection SET revision=$1 WHERE name=$2", &[&Uuid::new_v4(), &kind])
			.await?;
	}
	crate::state::commit(tx).await?;
	if kind == "sources" && status == 202 {
		let state = state.clone();
		let operation_id = v::id(&result, "id")?;
		tokio::spawn(async move {
			super::diagnostics::execute(state, id, operation_id).await;
		});
	}
	if status == 202 {
		return auth::accepted(result);
	}
	let mut r = auth::response(status, result);
	if status == 201 {
		r.headers_mut()
			.insert("location", format!("/api/v1/{kind}/{id}").parse().map_err(|_| ApiError::unavailable())?);
		if kind == "keys"
			&& let Some(rev) = safe["revision"].as_str()
		{
			r.headers_mut()
				.insert("etag", format!("\"{rev}\"").parse().map_err(|_| ApiError::unavailable())?);
		}
	}
	Ok(r)
}
async fn principal(tx: &tokio_postgres::Transaction<'_>, method: &str, id: Uuid, body: &Value, old: Option<&Value>) -> Result<(u16, Value)> {
	if method == "POST" && old.is_none() {
		v::fields(body, &["name", "enabled", "grants"], &["name", "grants"])?;
		v::grants(&body["grants"], 0)?;
		tx.execute(
			"INSERT INTO s3_principal(id,label,state) VALUES($1,$2,$3)",
			&[
				&id,
				&v::string(body, "name", 1, 200)?,
				&if v::boolean(body, "enabled", true)? { "active" } else { "blocked" },
			],
		)
		.await?;
	} else if method == "PATCH" && old.is_some() {
		v::fields(body, &["name", "enabled", "grants"], &[])?;
		if body.as_object().is_none_or(|o| o.is_empty()) {
			return Err(ApiError::invalid());
		}
		let old = old.ok_or(ApiError::invalid())?;
		let name = body.get("name").unwrap_or(&old["name"]).as_str().ok_or(ApiError::invalid())?;
		v::text(name, 1, 200)?;
		tx.execute(
			"UPDATE s3_principal SET label=$2,state=$3,public_revision=$4 WHERE id=$1",
			&[
				&id,
				&name,
				&if v::boolean(body, "enabled", old["enabled"].as_bool().unwrap_or(false))? {
					"active"
				} else {
					"blocked"
				},
				&Uuid::new_v4(),
			],
		)
		.await?;
	} else if method == "DELETE" && old.is_some() {
		v::fields(body, &[], &[])?;
		tx.execute(
			"UPDATE s3_principal SET state='deleted',deleted=true,public_revision=$2 WHERE id=$1",
			&[&id, &Uuid::new_v4()],
		)
		.await?;
		return Ok((204, Value::Null));
	} else {
		return Err(ApiError::new(404, "NotFound"));
	}
	if let Some(grants) = body.get("grants") {
		resources::set_grants(tx, "principals", id, grants).await?;
	}
	Ok((if old.is_none() { 201 } else { 200 }, resources::get(tx, "principals", id).await?))
}
