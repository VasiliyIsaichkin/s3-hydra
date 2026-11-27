use super::{Boundary, FRAME_BYTES, Management, PURPOSE, Position, cursor, private};
use crate::management::{ApiError, Result, auth};
use axum::{
	body::Body,
	http::{HeaderMap, header},
	response::{IntoResponse, Response},
};
use bytes::Bytes;
use serde_json::{Value, json};
use std::{convert::Infallible, sync::Arc, time::Duration};
use tokio::{
	sync::{OwnedSemaphorePermit, watch},
	time::Instant,
};

struct Connection {
	state: Arc<Management>,
	_session: Vec<u8>,
	_permit: OwnedSemaphorePermit,
}
impl Drop for Connection {
	fn drop(&mut self) {
		let mut sessions = self.state.feed.sessions.lock().expect("SSE session counter");
		if let Some(n) = sessions.get_mut(&self._session) {
			*n -= 1;
			if *n == 0 {
				sessions.remove(&self._session);
			}
		}
	}
}
impl Connection {
	fn admit(state: &Arc<Management>, current: &auth::Session) -> Result<Self> {
		let permit = state
			.feed
			.connections
			.clone()
			.try_acquire_owned()
			.map_err(|_| ApiError::new(429, "EventStreamLimit").retry_after(2))?;
		let mut sessions = state.feed.sessions.lock().expect("SSE session counter");
		let n = sessions.entry(current.token_hash.clone()).or_default();
		if *n >= state.feed.options.max_connections_per_session {
			return Err(ApiError::new(429, "EventSessionLimit").retry_after(2));
		}
		*n += 1;
		Ok(Self {
			state: state.clone(),
			_session: current.token_hash.clone(),
			_permit: permit,
		})
	}
}

struct Stream {
	connection: Connection,
	auth: HeaderMap,
	full: bool,
	position: Position,
	stop: watch::Receiver<bool>,
	next_heartbeat: Instant,
	begin: Option<&'static str>,
	done: bool,
}

pub(in crate::management) async fn subscribe(state: &Arc<Management>, headers: HeaderMap, query: Option<&str>) -> Result<Response> {
	if headers.contains_key(header::ORIGIN) {
		auth::origin(state, &headers)?;
	}
	if !state.lifecycle.is_serving() || *state.feed.draining.borrow() {
		return Err(ApiError::unavailable().retry_after(2));
	}
	let mut client = state.feed.pool.get().await.map_err(|_| ApiError::unavailable().retry_after(2))?;
	let tx = client
		.build_transaction()
		.read_only(true)
		.isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
		.start()
		.await?;
	let current = auth::session(&*tx, &headers).await?;
	let client_token = token(&headers, query)?;
	let boundary = Boundary::read(&*tx).await?;
	let scope = cursor::scope(&*tx, state, &current).await?;
	let start = client_token.as_deref().map(|raw| cursor::open::<Position>(state, PURPOSE, raw)).transpose()?;
	let begin = start.as_ref().map_or(Some("expired_cursor"), |position| {
		if position.scope.site != scope.site {
			Some("wrong_site")
		} else if !boundary.ready || position.epoch != boundary.epoch || position.scope.generation != scope.generation {
			Some("epoch_changed")
		} else if position.scope != scope {
			Some("authorization_changed")
		} else if position.sequence < boundary.floor || position.issued_at < boundary.now - state.feed.options.retention_seconds {
			Some("expired_cursor")
		} else if position.sequence > boundary.head || position.issued_at > boundary.now + 60 {
			Some("gap")
		} else {
			None
		}
	});
	let connection = Connection::admit(state, &current)?;
	drop(tx);
	drop(client);
	let mut auth = HeaderMap::new();
	if let Some(cookie) = headers.get(header::COOKIE) {
		auth.insert(header::COOKIE, cookie.clone());
	}
	let cursor = if begin.is_some() {
		boundary.position(scope, boundary.head)
	} else {
		start.ok_or(ApiError::invalid())?
	};
	let stream = Stream {
		connection,
		auth,
		full: current.full,
		position: cursor,
		stop: state.feed.draining.subscribe(),
		next_heartbeat: Instant::now() + Duration::from_secs(state.feed.options.heartbeat_seconds),
		begin,
		done: false,
	};
	let body = Body::from_stream(futures_util::stream::unfold(stream, |mut stream| async move {
		let bytes = stream.next().await?;
		Some((Ok::<Bytes, Infallible>(bytes), stream))
	}));
	let mut response = body.into_response();
	let fields = response.headers_mut();
	fields.insert(header::CONTENT_TYPE, "text/event-stream".parse().expect("constant header"));
	fields.insert(header::CACHE_CONTROL, "no-store".parse().expect("constant header"));
	fields.insert("x-accel-buffering", "no".parse().expect("constant header"));
	Ok(response)
}

fn token(headers: &HeaderMap, query: Option<&str>) -> Result<Option<String>> {
	if let Some(value) = headers.get("last-event-id") {
		if headers.get_all("last-event-id").iter().count() != 1 {
			return Err(ApiError::invalid());
		}
		return Ok(Some(value.to_str().map_err(|_| ApiError::invalid())?.to_owned()));
	}
	let mut cursor = None;
	for (name, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
		if name != "cursor" || cursor.is_some() {
			return Err(ApiError::invalid());
		}
		cursor = Some(value.into_owned());
	}
	Ok(cursor)
}

enum Batch {
	Empty,
	Events(Bytes),
	Resync(&'static str),
	Auth(&'static str),
}
impl Stream {
	async fn next(&mut self) -> Option<Bytes> {
		if self.done || *self.stop.borrow() {
			return None;
		}
		if let Some(reason) = self.begin.take() {
			return self.end("resync_required", "status", json!({"reason":reason,"action":"fetch_snapshot"}));
		}
		let state = self.connection.state.clone();
		let no_signal = Duration::from_secs(2);
		let mut stop = self.stop.clone();
		loop {
			// Arm the hint before checking PG. A lost hint is recovered by polling.
			let hint = state.feed.published.notified();
			tokio::pin!(hint);
			hint.as_mut().enable();
			let batch = tokio::select! {
				_ = stop.changed()=>return None,
				result=self.batch()=>result,
			};
			match batch {
				Ok(Batch::Events(bytes)) => return Some(bytes),
				Ok(Batch::Resync(reason)) => return self.end("resync_required", "status", json!({"reason":reason,"action":"fetch_snapshot"})),
				Ok(Batch::Auth(reason)) => return self.end("auth_changed", "session", json!({"reason":reason,"action":"reauthenticate"})),
				Err(_) => return self.end("resync_required", "status", json!({"reason":"gap","action":"fetch_snapshot"})),
				Ok(Batch::Empty) => {}
			}
			if Instant::now() >= self.next_heartbeat {
				self.next_heartbeat = Instant::now() + Duration::from_secs(state.feed.options.heartbeat_seconds);
				return Some(Bytes::from_static(b": heartbeat\n\n"));
			}
			tokio::select! {
				_ = stop.changed()=>return None,
				_ = &mut hint=>{},
				_ = tokio::time::sleep(no_signal.min(self.next_heartbeat.saturating_duration_since(Instant::now())))=>{},
			}
		}
	}

	fn end(&mut self, kind: &str, resource: &str, data: Value) -> Option<Bytes> {
		self.done = true;
		let token = cursor::seal(&self.connection.state, PURPOSE, &self.position).ok()?;
		encode(&token, kind, resource, None, None, data).ok().map(Bytes::from)
	}

	async fn batch(&mut self) -> Result<Batch> {
		let state = &self.connection.state;
		let mut client = state.feed.pool.get().await?;
		let tx = client
			.build_transaction()
			.read_only(true)
			.isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
			.start()
			.await?;
		let current = match auth::session(&*tx, &self.auth).await {
			Ok(current) => current,
			Err(error) if error.status == 401 => {
				let row = tx
					.query_opt(
						"SELECT CASE WHEN s.expires_at<=clock_timestamp() THEN 'expired'
					      WHEN s.revoked_at IS NULL AND s.auth_generation<>u.auth_generation THEN 'role_changed'
					      ELSE 'session_revoked' END FROM ui_session s JOIN ui_user u ON u.id=s.user_id WHERE s.token_hash=$1",
						&[&self.connection._session],
					)
					.await?;
				let reason = match row.as_ref().map(|r| r.get::<_, String>(0)).as_deref() {
					Some("expired") => "expired",
					Some("role_changed") => "role_changed",
					_ => "session_revoked",
				};
				return Ok(Batch::Auth(reason));
			}
			Err(error) => return Err(error),
		};
		let scope = cursor::scope(&*tx, state, &current).await?;
		let boundary = Boundary::read(&*tx).await?;
		if !boundary.ready || boundary.epoch != self.position.epoch || scope.generation != self.position.scope.generation {
			return Ok(Batch::Resync("epoch_changed"));
		}
		if scope != self.position.scope {
			return Ok(Batch::Auth("role_changed"));
		}
		if self.position.sequence < boundary.floor || self.position.sequence > boundary.head {
			return Ok(Batch::Resync("gap"));
		}
		let count = boundary.head - self.position.sequence;
		if count == 0 {
			return Ok(Batch::Empty);
		}
		let options = &state.feed.options;
		if count > options.pending_events || count * i64::from(FRAME_BYTES) > i64::from(options.pending_bytes) {
			return Ok(Batch::Resync("slow_consumer"));
		}
		let reservation = match state.feed.memory.clone().try_acquire_many_owned(count as u32 * FRAME_BYTES) {
			Ok(p) => p,
			Err(_) => return Ok(Batch::Resync("slow_consumer")),
		};
		let rows = tx
			.query(
				"SELECT sequence,kind,resource,item_id,revision,data FROM hydra.ui_feed_event
			  WHERE sequence>$1 AND sequence<=$2 ORDER BY sequence LIMIT $3",
				&[&self.position.sequence, &boundary.head, &count],
			)
			.await?;
		drop(tx);
		drop(client);
		if rows.len() as i64 != count {
			return Ok(Batch::Resync("gap"));
		}
		let mut raw = Vec::with_capacity((count as usize) * FRAME_BYTES as usize);
		for row in rows {
			let seq: i64 = row.get(0);
			if seq != self.position.sequence + 1 {
				return Ok(Batch::Resync("gap"));
			}
			let kind: &str = row.get(1);
			let resource: &str = row.get(2);
			if self.full || !private(resource) {
				let id = boundary.token(state, &scope, seq)?;
				let frame = encode(&id, kind, resource, row.get(3), row.get(4), row.get(5))?;
				if frame.len() > FRAME_BYTES as usize {
					return Ok(Batch::Resync("slow_consumer"));
				}
				raw.extend_from_slice(frame.as_bytes());
			}
			self.position.sequence = seq;
		}
		self.position.issued_at = boundary.now;
		if raw.is_empty() {
			return Ok(Batch::Empty);
		}
		Ok(Batch::Events(Bytes::from_owner(ReservedBytes {
			raw,
			_reservation: reservation,
		})))
	}
}

struct ReservedBytes {
	raw: Vec<u8>,
	_reservation: OwnedSemaphorePermit,
}
impl AsRef<[u8]> for ReservedBytes {
	fn as_ref(&self) -> &[u8] {
		&self.raw
	}
}

fn encode(id: &str, kind: &str, resource: &str, item: Option<uuid::Uuid>, revision: Option<&str>, data: Value) -> Result<String> {
	let mut value = json!({"eventId":id,"schemaVersion":1,"kind":kind,"resourceType":resource,"data":data});
	if let Some(item) = item {
		value["resourceId"] = json!(item);
	}
	if let Some(revision) = revision {
		value["revision"] = json!(revision);
	}
	let data = serde_json::to_string(&value).map_err(|_| ApiError::unavailable())?;
	Ok(format!("id: {id}\nevent: {kind}\ndata: {data}\n\n"))
}
