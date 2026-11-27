use s3_hydra::{
	management::Management,
	runtime::config::{CommandKind, Config, ValidatedConfig},
	state::database,
};
use secrecy::{ExposeSecret, SecretString};
use serde_json::{Value, json};
use std::{net::SocketAddr, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;
static FIXTURE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
#[path = "../shared/lifecycle.rs"]
pub(crate) mod lifecycle;
pub struct Reply {
	pub status: u16,
	pub body: Value,
	pub raw: String,
}
pub struct Session {
	pub cookie: String,
	pub csrf: String,
}
pub struct Fixture {
	_guard: tokio::sync::MutexGuard<'static, ()>,
	pub state: Arc<Management>,
	pub owner: s3_hydra::state::database::Pool,
	pub config: ValidatedConfig,
	address: SocketAddr,
	shutdown: tokio::sync::oneshot::Sender<()>,
	server: tokio::task::JoinHandle<()>,
	login: String,
}
impl Fixture {
	pub async fn new() -> Self {
		let guard = FIXTURE_LOCK.lock().await;
		let path = std::env::var("HYDRA_STATE_TEST_CONFIG").expect("real TLS fixture is mandatory");
		let source = std::fs::read_to_string(path).unwrap();
		let config = Config::parse(&source).unwrap().validate(CommandKind::Serve).unwrap();
		let migration = Config::parse(&source).unwrap().validate(CommandKind::Migrate).unwrap();
		let owner = database::pool(&migration.config.database, migration.migration_dsn.as_ref().unwrap(), 2).unwrap();
		lifecycle::control("stop").await;
		lifecycle::reset_policy_fixture().await;
		// P02 deliberately inserts non-cryptographic ciphertext fixtures. Each P03
		// case starts an isolated disposable schema; never treat those as valid keys.
		owner
			.get()
			.await
			.unwrap()
			.batch_execute("DROP SCHEMA IF EXISTS hydra_projection_2 CASCADE; DROP SCHEMA IF EXISTS hydra_projection_1 CASCADE; DROP SCHEMA hydra CASCADE")
			.await
			.unwrap();
		s3_hydra::state::migrations::migrate(&migration).await.unwrap();
		let pool = database::Pools::new(&config.config.database, config.postgres_dsn.as_ref().unwrap())
			.unwrap()
			.management;
		let state = Management::new(&config, pool).await.unwrap();
		let login = Uuid::new_v4().to_string();
		let id = Uuid::new_v4();
		let hash = state.passwords.hash(SecretString::from("synthetic-s03-password-canary")).await.unwrap();
		let db = state.pool.get().await.unwrap();
		db.execute(
			"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,$2,'fixture','full_access','active')",
			&[&id, &login],
		)
		.await
		.unwrap();
		db.execute(
			"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
			&[&id, &hash.expose_secret()],
		)
		.await
		.unwrap();
		drop(db);
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let address = listener.local_addr().unwrap();
		let (shutdown, done) = tokio::sync::oneshot::channel();
		let router = s3_hydra::management::router(state.clone());
		let server = tokio::spawn(async move {
			axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>())
				.with_graceful_shutdown(async {
					let _ = done.await;
				})
				.await
				.unwrap();
		});
		let fixture = Self {
			_guard: guard,
			state,
			owner,
			config,
			address,
			shutdown,
			server,
			login,
		};
		lifecycle::control("restart").await;
		fixture
	}
	pub async fn bucket(&self) -> Uuid {
		let id = Uuid::new_v4();
		self.state
			.pool
			.get()
			.await
			.unwrap()
			.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,$2)", &[&id, &id.to_string()])
			.await
			.unwrap();
		id
	}
	pub async fn login(&self) -> Session {
		self.login_as(&self.login, "synthetic-s03-password-canary").await
	}
	pub async fn login_as(&self, login: &str, password: &str) -> Session {
		let response = self
			.call(
				"POST",
				"/auth/login",
				json!({"login":login,"password":password}),
				&Session {
					cookie: String::new(),
					csrf: String::new(),
				},
				None,
				None,
			)
			.await;
		assert_eq!(response.status, 200);
		let cookie = response
			.raw
			.lines()
			.find_map(|l| l.strip_prefix("set-cookie: "))
			.unwrap()
			.split(';')
			.next()
			.unwrap()
			.into();
		Session {
			cookie,
			csrf: response.body["csrfToken"].as_str().unwrap().into(),
		}
	}
	pub async fn call(&self, method: &str, path: &str, body: Value, session: &Session, revision: Option<&str>, idem: Option<&str>) -> Reply {
		let mut stream = tokio::net::TcpStream::connect(self.address).await.unwrap();
		let body = if body.is_null() { String::new() } else { body.to_string() };
		let revision = revision.map(|r| format!("If-Match: \"{r}\"\r\n")).unwrap_or_default();
		let idem = idem.map(str::to_owned).unwrap_or_else(|| Uuid::new_v4().to_string());
		let request = format!(
			"{method} /api/v1{path} HTTP/1.1\r\nHost: localhost\r\nOrigin: {}\r\nCookie: {}\r\nX-CSRF-Token: {}\r\nIdempotency-Key: {idem}\r\n{revision}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
			self.state.origin,
			session.cookie,
			session.csrf,
			body.len()
		);
		stream.write_all(request.as_bytes()).await.unwrap();
		let mut raw = String::new();
		stream.read_to_string(&mut raw).await.unwrap();
		let status = raw.split_whitespace().nth(1).unwrap().parse().unwrap();
		let payload = raw.split_once("\r\n\r\n").unwrap().1;
		let body = if payload.is_empty() {
			Value::Null
		} else {
			serde_json::from_str(payload).expect("valid JSON response")
		};
		Reply { status, body, raw }
	}
	pub async fn expect(&self, method: &str, path: &str, body: Value, session: &Session, revision: Option<&str>, status: u16) {
		let result = self.call(method, path, body, session, revision, None).await;
		assert_eq!(result.status, status, "code {:?}", result.body["code"]);
	}
	pub async fn rotated(&self, old: bool, wrong: bool) -> Arc<Management> {
		self.ring(old, wrong, false).await
	}
	pub async fn restore_ring(&self) -> Arc<Management> {
		self.ring(true, false, true).await
	}
	async fn ring(&self, old: bool, wrong: bool, restore: bool) -> Arc<Management> {
		let mut value: Value = serde_json::from_str(self.config.master_keyring.as_ref().unwrap().expose_secret()).unwrap();
		let new = "00000000-0000-4000-8000-000000000003";
		if !old {
			value["keys"] = json!({});
		}
		if !restore {
			value["activeKeyId"] = json!(new);
		}
		value["keys"][new] = json!(if wrong {
			"AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwM="
		} else {
			"AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI="
		});
		let source = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").expect("real TLS fixture is mandatory")).unwrap();
		let mut config = Config::parse(&source).unwrap().validate(CommandKind::Serve).unwrap();
		config.master_keyring = Some(SecretString::from(value.to_string()));
		Management::new(&config, self.state.pool.clone()).await.unwrap()
	}
	pub async fn stop(self) {
		let _ = self.shutdown.send(());
		self.server.await.unwrap();
	}
}
