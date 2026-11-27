#![allow(dead_code)]

use super::support::Database;
use s3_hydra::{
	management::{self, Management},
	runtime::config::{CommandKind, Config},
	security,
};
use secrecy::ExposeSecret;
use serde_json::{Value, json};
use std::{collections::BTreeMap, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
	io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
	net::TcpStream,
	sync::watch,
};
use uuid::Uuid;

pub struct Login {
	pub id: Uuid,
	cookie: String,
	token_hash: Vec<u8>,
	pub csrf: String,
}
impl Login {
	pub async fn new(db: &Database, full: bool) -> Self {
		let id = Uuid::new_v4();
		let client = db.pool.get().await.unwrap();
		client
			.execute(
				"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,$2,'P14 fixture',$3,'active')",
				&[&id, &id.to_string(), &if full { "full_access" } else { "read_only" }],
			)
			.await
			.unwrap();
		let token = security::random_token().unwrap();
		let csrf = security::csrf(&token).expose_secret().to_owned();
		let token_hash = security::hash(token.expose_secret().as_bytes());
		client
			.execute(
				"INSERT INTO ui_session(token_hash,user_id,auth_generation,csrf_hash,expires_at) VALUES($1,$2,0,$3,clock_timestamp()+interval '1 hour')",
				&[&token_hash, &id, &security::hash(csrf.as_bytes())],
			)
			.await
			.unwrap();
		Self {
			id,
			csrf,
			token_hash,
			cookie: format!("__Host-hydra_session={}", token.expose_secret()),
		}
	}
	pub async fn revoke(&self, db: &Database) {
		let client = db.pool.get().await.unwrap();
		client
			.execute("UPDATE ui_session SET revoked_at=clock_timestamp() WHERE token_hash=$1", &[&self.token_hash])
			.await
			.unwrap();
	}
}

pub struct App {
	pub state: Arc<Management>,
	address: SocketAddr,
	listener: tokio::task::JoinHandle<()>,
	events: tokio::task::JoinHandle<()>,
	stop: watch::Sender<bool>,
}
impl Drop for App {
	fn drop(&mut self) {
		let _ = self.stop.send(true);
		self.listener.abort();
		self.events.abort();
	}
}
impl App {
	pub async fn new(db: &Database, settings: Value) -> Self {
		let source = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").expect("owned TLS PG")).unwrap();
		let mut cfg: Value = serde_json::from_str(&source).unwrap();
		cfg["management"]["events"] = settings;
		let config = Config::parse(&cfg.to_string()).unwrap().validate(CommandKind::Serve).unwrap();
		let state = Management::new(&config, db.pool.clone()).await.unwrap();
		let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let address = l.local_addr().unwrap();
		let router = management::router(state.clone());
		let listener = tokio::spawn(async move {
			axum::serve(l, router.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap();
		});
		let (stop, rx) = watch::channel(false);
		let events = tokio::spawn(management::run_events(state.clone(), rx));
		Self {
			state,
			address,
			listener,
			events,
			stop,
		}
	}
	pub async fn request(&self, method: &str, path: &str, login: Option<&Login>, overrides: &[(&str, &str)], body: Value) -> Reply {
		let payload = if body.is_null() {
			String::new()
		} else {
			serde_json::to_string(&body).unwrap()
		};
		let mut headers = BTreeMap::from([
			("host", "localhost".to_owned()),
			("connection", "close".to_owned()),
			("content-type", "application/json".to_owned()),
			("origin", self.state.origin.clone()),
		]);
		if let Some(login) = login {
			headers.insert("cookie", login.cookie.clone());
			headers.insert("x-csrf-token", login.csrf.clone());
		}
		headers.extend(overrides.iter().map(|(key, val)| (*key, (*val).to_owned())));
		let header_text: String = headers.iter().map(|(k, v)| format!("{k}: {v}\r\n")).collect();
		let raw = format!(
			"{method} /api/v1{path} HTTP/1.1\r\n{header_text}Content-Length: {}\r\n\r\n{payload}",
			payload.len()
		);
		let mut socket = TcpStream::connect(self.address).await.unwrap();
		socket.write_all(raw.as_bytes()).await.unwrap();
		let mut stream = BufReader::new(socket);
		let (status, headers) = tokio::time::timeout(Duration::from_secs(12), async {
			let mut line = String::new();
			stream.read_line(&mut line).await.unwrap();
			let status = line.split_whitespace().nth(1).expect("HTTP response status").parse().unwrap();
			let mut headers = BTreeMap::new();
			loop {
				line.clear();
				stream.read_line(&mut line).await.unwrap();
				if line == "\r\n" {
					break;
				}
				let (name, value) = line.split_once(':').expect("HTTP response header");
				headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
			}
			(status, headers)
		})
		.await
		.expect("HTTP headers timeout");
		Reply { status, headers, stream }
	}
	pub async fn get(&self, path: &str, login: &Login) -> Value {
		let r = self.request("GET", path, Some(login), &[], Value::Null).await;
		assert_eq!(r.status, 200, "GET {path}");
		r.json().await
	}
	pub async fn snapshot(&self, login: &Login) -> Value {
		self.get("/snapshot?pageSize=2", login).await
	}
	pub async fn events(&self, login: &Login, cursor: &str) -> Reply {
		self.request("GET", "/events", Some(login), &[("last-event-id", cursor)], Value::Null).await
	}
	pub async fn patch_settings(&self, login: &Login, old: &str, idem: Uuid, mode: &str) -> Reply {
		self.request(
			"PATCH",
			"/settings",
			Some(login),
			&[("if-match", &format!("\"{old}\"")), ("idempotency-key", &idem.to_string())],
			json!({"clientAuthMode":mode}),
		)
		.await
	}
}
pub struct Reply {
	pub status: u16,
	pub headers: BTreeMap<String, String>,
	stream: BufReader<TcpStream>,
}
impl Reply {
	pub async fn json(mut self) -> Value {
		let mut body = Vec::new();
		tokio::time::timeout(Duration::from_secs(12), self.stream.read_to_end(&mut body))
			.await
			.unwrap()
			.unwrap();
		if body.is_empty() {
			Value::Null
		} else {
			serde_json::from_slice(&body).unwrap()
		}
	}
	pub async fn event(&mut self, matches: impl Fn(&Value) -> bool) -> Value {
		tokio::time::timeout(Duration::from_secs(15), async {
			let mut line = String::new();
			let mut id = String::new();
			let mut event = String::new();
			loop {
				line.clear();
				assert_ne!(self.stream.read_line(&mut line).await.unwrap(), 0, "SSE closed before expected event");
				if let Some(value) = line.trim_end().strip_prefix("id: ") {
					id = value.to_owned();
				} else if let Some(value) = line.trim_end().strip_prefix("event: ") {
					event = value.to_owned();
				} else if let Some(value) = line.trim_end().strip_prefix("data: ") {
					let dto: Value = serde_json::from_str(value).unwrap();
					assert_eq!(dto["eventId"], id);
					assert_eq!(dto["kind"], event);
					assert_eq!(dto["schemaVersion"], 1);
					if matches(&dto) {
						return dto;
					}
				}
			}
		})
		.await
		.expect("SSE frame timeout")
	}
}
