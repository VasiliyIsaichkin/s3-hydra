use super::{ApiError, Management, Result, audit, cursor, pages, resources, routes, validation};
use crate::security::{csrf, hash, random_token};
use axum::{
	Json,
	extract::{ConnectInfo, Request, State},
	http::{HeaderMap, StatusCode},
	response::{IntoResponse, Response},
};
use secrecy::{ExposeSecret, SecretString};
use serde_json::{Value, json};
use std::{net::SocketAddr, sync::Arc};
use subtle::ConstantTimeEq;
use uuid::Uuid;
pub struct Session {
	pub user: Uuid,
	pub token_hash: Vec<u8>,
	pub csrf: SecretString,
	pub dto: Value,
	pub full: bool,
	pub generation: i64,
}
pub async fn session<C: tokio_postgres::GenericClient + Sync>(client: &C, headers: &HeaderMap) -> Result<Session> {
	let cookie = headers.get("cookie").and_then(|h| h.to_str().ok()).ok_or(ApiError::new(401, "Unauthorized"))?;
	let tokens: Vec<_> = cookie.split(';').filter_map(|s| s.trim().strip_prefix("__Host-hydra_session=")).collect();
	if tokens.len() != 1 || tokens[0].len() != 43 {
		return Err(ApiError::new(401, "Unauthorized"));
	}
	let token = SecretString::from(tokens[0]);
	let token_hash = hash(token.expose_secret().as_bytes());
	let row=client.query_opt("SELECT u.id,u.role,s.csrf_hash,jsonb_build_object('user',jsonb_build_object('id',u.id,'login',normalized_login,'displayName',display_name,'role',role,'revision',public_revision),'issuedAt',to_char(issued_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),'expiresAt',to_char(expires_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),'authorizationGeneration',s.auth_generation::text) FROM ui_session s JOIN ui_user u ON u.id=s.user_id WHERE token_hash=$1 AND s.revoked_at IS NULL AND s.expires_at>clock_timestamp() AND s.auth_generation=u.auth_generation AND u.state='active' AND NOT u.deleted",&[&token_hash]).await?.ok_or(ApiError::new(401,"Unauthorized"))?;
	let csrf = csrf(&token);
	let stored: Vec<u8> = row.get(2);
	if !bool::from(stored.ct_eq(&hash(csrf.expose_secret().as_bytes()))) {
		return Err(ApiError::new(401, "Unauthorized"));
	}
	let mut dto: Value = row.get(3);
	let generation = dto["authorizationGeneration"]
		.as_str()
		.and_then(|n| n.parse().ok())
		.ok_or(ApiError::unavailable())?;
	dto["csrfToken"] = json!(csrf.expose_secret());
	Ok(Session {
		user: row.get(0),
		full: row.get::<_, String>(1) == "full_access",
		generation,
		token_hash,
		csrf,
		dto,
	})
}
pub fn origin(state: &Management, headers: &HeaderMap) -> Result<()> {
	if headers.get("origin").and_then(|h| h.to_str().ok()) != Some(state.origin.as_str()) {
		return Err(ApiError::new(403, "OriginRejected"));
	}
	Ok(())
}
pub fn check_csrf(session: &Session, headers: &HeaderMap) -> Result<()> {
	let supplied = headers
		.get("x-csrf-token")
		.and_then(|h| h.to_str().ok())
		.ok_or(ApiError::new(403, "CsrfRejected"))?;
	if !bool::from(supplied.as_bytes().ct_eq(session.csrf.expose_secret().as_bytes())) {
		return Err(ApiError::new(403, "CsrfRejected"));
	}
	Ok(())
}
pub fn response(status: u16, value: Value) -> Response {
	let revision = value.get("revision").and_then(Value::as_str).map(str::to_owned);
	let mut r = if status == 204 {
		StatusCode::NO_CONTENT.into_response()
	} else {
		(StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR), Json(value)).into_response()
	};
	r.headers_mut().insert("cache-control", "no-store".parse().unwrap());
	if let Some(revision) = revision {
		r.headers_mut().insert("etag", format!("\"{revision}\"").parse().unwrap());
	}
	r
}
pub fn accepted(value: Value) -> Result<Response> {
	let id = validation::id(&value, "id")?;
	let mut result = response(202, value);
	result
		.headers_mut()
		.insert("location", format!("/api/v1/operations/{id}").parse().map_err(|_| ApiError::unavailable())?);
	Ok(result)
}
pub async fn dispatch(State(state): State<Arc<Management>>, ConnectInfo(peer): ConnectInfo<SocketAddr>, request: Request) -> Response {
	#[cfg(feature = "embedded-ui")]
	if let Some(response) = super::assets::reply(&request) {
		return response;
	}
	let id = Uuid::new_v4();
	audit::REQUEST_ID
		.scope(id, async {
			let mut actor = None;
			let route = routes::lookup(request.method().as_str(), request.uri().path());
			let mut response = match route {
				Some(route) => match handle(&state, peer, request, route, &mut actor).await {
					Ok(r) => r,
					Err(e) => {
						if let Some(actor) = actor
							&& audit::denied(&state, actor, &route.operation_id, &e).await.is_err()
						{
							eprintln!("management_denial_audit_unavailable");
							ApiError::unavailable().into_response()
						} else if e.status == 503 && route.operation_id == "subscribeEvents" {
							e.retry_after(2).into_response()
						} else {
							e.into_response()
						}
					}
				},
				None => ApiError::new(404, "NotFound").into_response(),
			};
			response.headers_mut().insert("x-request-id", id.to_string().parse().expect("UUID header"));
			response
		})
		.await
}
async fn handle(state: &Arc<Management>, peer: SocketAddr, request: Request, route: &routes::Route, actor: &mut Option<Uuid>) -> Result<Response> {
	let (parts, body) = request.into_parts();
	let path = parts.uri.path();
	let method = parts.method.as_str();
	let _admission = if method != "GET" {
		Some(state.lifecycle.admit().ok_or(ApiError::unavailable())?)
	} else {
		None
	};
	if route.anonymous() {
		origin(state, &parts.headers)?;
		let client = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
		state.recovery.check(&**client).await.map_err(|_| ApiError::unavailable())?;
		drop(client);
		let bytes = axum::body::to_bytes(body, state.max_body)
			.await
			.map_err(|_| ApiError::new(413, "RequestTooLarge"))?;
		let value: Value = serde_json::from_slice(&bytes).map_err(|_| ApiError::invalid())?;
		return login(state, &parts.headers, peer, value).await;
	}
	if route.operation_id == "subscribeEvents" {
		return super::feed::subscribe(state, parts.headers, parts.uri.query()).await;
	}
	let mut client = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
	if method == "GET" {
		let tx = client
			.build_transaction()
			.isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
			.read_only(true)
			.start()
			.await?;
		let current = session(&*tx, &parts.headers).await?;
		*actor = Some(current.user);
		if !route.allows(current.full) {
			return Err(ApiError::new(403, "Forbidden"));
		}
		if path == "/api/v1/auth/session" {
			return Ok(response(200, current.dto));
		}
		let segments: Vec<_> = path.trim_start_matches("/api/v1/").split('/').collect();
		let value = match segments.as_slice() {
			["overview", "attention"] => super::attention::get(&*tx, state.recovery.site).await?,
			["snapshot"] => super::feed::snapshot(&*tx, state, &current, parts.uri.query()).await?,
			["recovery", "s3"] => super::s3_recovery::status(&*tx).await?,
			["recovery", "s3", "previews", id] => super::s3_recovery::preview(&*tx, Uuid::parse_str(id).map_err(|_| ApiError::invalid())?).await?,
			["recovery", "s3", "previews", id, "conflicts"] => {
				let scope = cursor::scope(&*tx, state, &current).await?;
				pages::conflicts(
					&*tx,
					state,
					&scope,
					Uuid::parse_str(id).map_err(|_| ApiError::invalid())?,
					&pages::Query::parse(parts.uri.query())?,
				)
				.await?
			}
			["snapshots"] => {
				let scope = cursor::scope(&*tx, state, &current).await?;
				pages::snapshots(&*tx, state, &scope, &pages::Query::parse(parts.uri.query())?).await?
			}
			["snapshots", id] => super::recovery::snapshot(&*tx, Uuid::parse_str(id).map_err(|_| ApiError::invalid())?).await?,
			["sites", id, "rejoin"] => super::recovery::options(&*tx, state, Uuid::parse_str(id).map_err(|_| ApiError::invalid())?).await?,
			["recovery", "compaction"] => super::recovery::compaction(&*tx, state).await?,
			["operations", id] => super::operations::get(&*tx, Uuid::parse_str(id).map_err(|_| ApiError::invalid())?).await?,
			["status"] => super::status::status(&*tx, state).await?,
			["sites", id] => {
				super::status::site(
					&*tx,
					Uuid::parse_str(id).map_err(|_| ApiError::invalid())?,
					state.peer_context.map_or(state.recovery.site, |p| p.primary),
				)
				.await?
			}
			["buckets", id, "policy"] => super::policies::get(&*tx, Uuid::parse_str(id).map_err(|_| ApiError::invalid())?).await?,
			["buckets", id, "sources", source] => {
				super::bindings::get(
					&*tx,
					Uuid::parse_str(id).map_err(|_| ApiError::invalid())?,
					Uuid::parse_str(source).map_err(|_| ApiError::invalid())?,
				)
				.await?
			}
			["buckets", id, "sources"] => {
				let scope = cursor::scope(&*tx, state, &current).await?;
				super::pages::bindings(
					&*tx,
					state,
					&scope,
					Uuid::parse_str(id).map_err(|_| ApiError::invalid())?,
					&pages::Query::parse(parts.uri.query())?,
				)
				.await?
			}
			["sources", id, "capabilities"] => super::capability_dto::get(&*tx, Uuid::parse_str(id).map_err(|_| ApiError::invalid())?).await?,
			["settings"] => resources::settings(&*tx).await?,
			[kind] => {
				let scope = cursor::scope(&*tx, state, &current).await?;
				pages::list(&*tx, state, &scope, current.full, kind, &pages::Query::parse(parts.uri.query())?).await?
			}
			[kind, id] => resources::get(&*tx, kind, Uuid::parse_str(id).map_err(|_| ApiError::invalid())?).await?,
			_ => return Err(ApiError::new(404, "NotFound")),
		};
		let revision = value
			.get("bucketRevision")
			.or_else(|| value.get("revision"))
			.and_then(Value::as_str)
			.map(str::to_owned);
		let mut result = response(200, value);
		if let Some(revision) = revision {
			result
				.headers_mut()
				.insert("etag", format!("\"{revision}\"").parse().map_err(|_| ApiError::unavailable())?);
		}
		return Ok(result);
	}
	state.recovery.check(&**client).await.map_err(|_| ApiError::unavailable())?;
	let current = session(&**client, &parts.headers).await?;
	*actor = Some(current.user);
	if !route.allows(current.full) {
		return Err(ApiError::new(403, "Forbidden"));
	}
	origin(state, &parts.headers)?;
	check_csrf(&current, &parts.headers)?;
	for header in &route.required_headers {
		match header.as_str() {
			"if-match" => {
				validation::supplied_etag(&parts.headers)?;
			}
			"idempotency-key" => {
				super::idempotency::key(&parts.headers)?;
			}
			_ => {}
		}
	}
	if method == "POST" && path == "/api/v1/auth/logout" {
		let tx = client.transaction().await?;
		audit::tag(&tx).await?;
		tx.execute("UPDATE ui_session SET revoked_at=clock_timestamp() WHERE token_hash=$1", &[&current.token_hash])
			.await?;
		tx.execute(
			"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result) VALUES($1,'ui_user',$2,'logout','{}','success')",
			&[&Uuid::new_v4(), &current.user],
		)
		.await?;
		crate::state::commit(tx).await?;
		let mut r = response(204, Value::Null);
		r.headers_mut().insert(
			"set-cookie",
			"__Host-hydra_session=; Max-Age=0; Path=/; Secure; HttpOnly; SameSite=Strict".parse().unwrap(),
		);
		return Ok(r);
	}
	let segments: Vec<_> = path.trim_start_matches("/api/v1/").split('/').collect();
	let local_reveal = method == "POST" && matches!(segments.as_slice(), ["keys" | "credentials", _, "reveal"]);
	if !state.is_writer() && !local_reveal {
		return Err(ApiError::new(503, "StandbyReadOnly"));
	}
	drop(client);
	let bytes = axum::body::to_bytes(body, state.max_body)
		.await
		.map_err(|_| ApiError::new(413, "RequestTooLarge"))?;
	let value: Value = if bytes.is_empty() {
		json!({})
	} else {
		serde_json::from_slice(&bytes).map_err(|_| ApiError::invalid())?
	};
	if method == "POST"
		&& matches!(
			segments.as_slice(),
			["snapshots"]
				| ["sites", _, "rejoin" | "replacement"]
				| ["recovery", "compaction"]
				| ["recovery", "s3", "previews"]
				| ["recovery", "s3", "previews", _, "apply" | "resolutions"]
		) {
		return super::recovery::mutate(state, &parts.headers, &segments, value).await;
	}
	if let ["buckets", id, "sources", source] = segments.as_slice()
		&& method == "DELETE"
	{
		return super::bindings::detach(
			state,
			&parts.headers,
			Uuid::parse_str(id).map_err(|_| ApiError::invalid())?,
			Uuid::parse_str(source).map_err(|_| ApiError::invalid())?,
			value,
		)
		.await;
	}
	if let ["buckets", id, "sources", source] = segments.as_slice()
		&& method == "PATCH"
	{
		return super::bindings::mutate(
			state,
			&parts.headers,
			Uuid::parse_str(id).map_err(|_| ApiError::invalid())?,
			Uuid::parse_str(source).map_err(|_| ApiError::invalid())?,
			false,
			value,
		)
		.await;
	}
	if let ["buckets", id, "sources", source, "reconcile"] = segments.as_slice()
		&& method == "POST"
	{
		return super::bindings::mutate(
			state,
			&parts.headers,
			Uuid::parse_str(id).map_err(|_| ApiError::invalid())?,
			Uuid::parse_str(source).map_err(|_| ApiError::invalid())?,
			true,
			value,
		)
		.await;
	}
	if let ["sources", id, "diagnostics"] = segments.as_slice()
		&& method == "POST"
	{
		return super::diagnostics::start(state.clone(), &parts.headers, Uuid::parse_str(id).map_err(|_| ApiError::invalid())?, value).await;
	}
	if let ["buckets", id, "sources"] = segments.as_slice()
		&& method == "POST"
	{
		return super::admission::attach(state, &parts.headers, Uuid::parse_str(id).map_err(|_| ApiError::invalid())?, value).await;
	}
	super::mutation::mutate(state, &parts.headers, method, path, value).await
}
async fn login(state: &Management, headers: &HeaderMap, peer: SocketAddr, value: Value) -> Result<Response> {
	validation::fields(&value, &["login", "password"], &["login", "password"])?;
	let login = validation::string(&value, "login", 1, 128)?.to_lowercase();
	let password = SecretString::from(validation::string(&value, "password", 1, 1024)?);
	let mut client = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
	let tx = client.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock(3829910764)", &[]).await?;
	tx.execute("DELETE FROM login_attempt WHERE attempted_at < clock_timestamp()-interval '1 minute'", &[])
		.await?;
	let login_hash = hash(login.as_bytes());
	let ip_hash = hash(peer.ip().to_string().as_bytes());
	let row = tx
		.query_one(
			"SELECT count(*) FILTER(WHERE login_hash=$1),count(*) FILTER(WHERE ip_hash=$2) FROM login_attempt WHERE failed",
			&[&login_hash, &ip_hash],
		)
		.await?;
	if row.get::<_, i64>(0) >= 5 || row.get::<_, i64>(1) >= 20 {
		return Err(ApiError::new(429, "RateLimited"));
	}
	let attempt = Uuid::new_v4();
	tx.execute(
		"INSERT INTO login_attempt(id,login_hash,ip_hash) VALUES($1,$2,$3)",
		&[&attempt, &login_hash, &ip_hash],
	)
	.await?;
	let user=tx.query_opt("SELECT u.id,c.password_hash,u.auth_generation FROM ui_user u JOIN local_credential c ON c.user_id=u.id WHERE normalized_login=$1 AND state='active' AND NOT deleted",&[&login]).await?;
	crate::state::commit(tx).await?;
	drop(client);
	let password_hash = user
		.as_ref()
		.map(|u| SecretString::from(u.get::<_, String>(1)))
		.unwrap_or_else(|| state.dummy_hash.clone());
	let matches = state.passwords.verify(password, password_hash).await.map_err(|_| ApiError::unavailable())?;
	if !matches || user.is_none() {
		return Err(ApiError::new(401, "Unauthorized"));
	}
	let user = user.ok_or(ApiError::new(401, "Unauthorized"))?;
	let id: Uuid = user.get(0);
	let generation: i64 = user.get(2);
	let token = random_token()?;
	let csrf = csrf(&token);
	let mut client = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
	let tx = client.transaction().await?;
	let valid = tx
		.query_opt(
			"SELECT id FROM ui_user WHERE id=$1 AND auth_generation=$2 AND state='active' FOR SHARE",
			&[&id, &generation],
		)
		.await?;
	if valid.is_none() {
		return Err(ApiError::new(401, "Unauthorized"));
	}
	tx.execute(
		"INSERT INTO ui_session(token_hash,user_id,auth_generation,csrf_hash,expires_at) VALUES($1,$2,$3,$4,clock_timestamp()+interval '8 hours')",
		&[
			&hash(token.expose_secret().as_bytes()),
			&id,
			&generation,
			&hash(csrf.expose_secret().as_bytes()),
		],
	)
	.await?;
	tx.execute("UPDATE login_attempt SET failed=false WHERE id=$1", &[&attempt]).await?;
	audit::tag(&tx).await?;
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result) VALUES($1,'ui_user',$2,'login','{}','success')",
		&[&Uuid::new_v4(), &id],
	)
	.await?;
	crate::state::commit(tx).await?;
	let mut headers = headers.clone();
	headers.insert(
		"cookie",
		format!("__Host-hydra_session={}", token.expose_secret())
			.parse()
			.map_err(|_| ApiError::unavailable())?,
	);
	let mut r = response(200, session(&**client, &headers).await?.dto);
	r.headers_mut().insert(
		"set-cookie",
		format!(
			"__Host-hydra_session={}; Max-Age=28800; Path=/; Secure; HttpOnly; SameSite=Strict",
			token.expose_secret()
		)
		.parse()
		.map_err(|_| ApiError::unavailable())?,
	);
	Ok(r)
}
