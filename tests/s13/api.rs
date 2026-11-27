use super::support::Database;
use s3_hydra::{
	management::Management,
	runtime::config::{CommandKind, Config},
	security,
};
use secrecy::ExposeSecret;
use serde_json::{Value, json};
use std::{net::SocketAddr, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;
pub(super) struct Session {
	cookie: String,
	csrf: String,
}
pub(super) async fn session(db: &Database, full: bool) -> Session {
	let token = security::random_token().unwrap();
	let csrf = security::csrf(&token);
	let id = Uuid::new_v4();
	let c = db.pool.get().await.unwrap();
	c.execute(
		"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,$2,'recovery API fixture',$3,'active')",
		&[&id, &id.to_string(), &if full { "full_access" } else { "read_only" }],
	)
	.await
	.unwrap();
	c.execute(
		"INSERT INTO ui_session(token_hash,user_id,auth_generation,csrf_hash,expires_at) VALUES($1,$2,0,$3,clock_timestamp()+interval '1 hour')",
		&[
			&security::hash(token.expose_secret().as_bytes()),
			&id,
			&security::hash(csrf.expose_secret().as_bytes()),
		],
	)
	.await
	.unwrap();
	Session {
		cookie: format!("__Host-hydra_session={}", token.expose_secret()),
		csrf: csrf.expose_secret().to_string(),
	}
}
pub(super) async fn call(
	endpoint: (SocketAddr, &Management),
	method: &str,
	path: &str,
	body: Value,
	session: &Session,
	revision: Option<&str>,
	idem: Uuid,
) -> (u16, Value) {
	let (address, state) = endpoint;
	let body = serde_json::to_string(&body).unwrap();
	let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
	let etag = revision.map(|s| format!("If-Match: \"{s}\"\r\n")).unwrap_or_default();
	let raw = format!(
		"{method} /api/v1{path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nOrigin: {}\r\nCookie: {}\r\nX-CSRF-Token: {}\r\nIdempotency-Key: {idem}\r\n{etag}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
		state.origin,
		session.cookie,
		session.csrf,
		body.len()
	);
	stream.write_all(raw.as_bytes()).await.unwrap();
	let mut reply = Vec::new();
	stream.read_to_end(&mut reply).await.unwrap();
	let text = String::from_utf8(reply).unwrap();
	let (header, body) = text.split_once("\r\n\r\n").unwrap();
	let status = header.split_whitespace().nth(1).unwrap().parse().unwrap();
	(status, serde_json::from_str(body).unwrap())
}
struct Stop(tokio::task::AbortHandle);
impl Drop for Stop {
	fn drop(&mut self) {
		self.0.abort();
	}
}
#[tokio::test]
async fn p13_s3_recovery_management_is_readable_without_secrets_and_requires_full_access_for_actions() {
	let db = Database::fresh(true).await;
	let config = Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap())
		.unwrap()
		.validate(CommandKind::Serve)
		.unwrap();
	s3_hydra::recovery::reconstruction::arm(&config, &db.pool).await.unwrap();
	let state = Management::new(&config, db.pool.clone()).await.unwrap();
	let reader = session(&db, false).await;
	let admin = session(&db, true).await;
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let router = s3_hydra::management::router(state.clone());
	let task = tokio::spawn(async move {
		axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap();
	});
	let _stop = Stop(task.abort_handle());
	let (status, dto) = call((address, &state), "GET", "/recovery/s3", json!({}), &reader, None, Uuid::new_v4()).await;
	assert_eq!(status, 200);
	assert_eq!(dto["state"], "inert");
	assert_eq!(dto["nativeWorkEnabled"], false);
	let body = json!({"reason":"new recovery preview","buckets":[]});
	assert_eq!(
		call((address, &state), "POST", "/recovery/s3/previews", body.clone(), &reader, None, Uuid::new_v4())
			.await
			.0,
		403
	);
	assert_eq!(
		call((address, &state), "POST", "/recovery/s3/previews", body.clone(), &admin, None, Uuid::new_v4())
			.await
			.0,
		400
	);
	assert!(!dto.to_string().contains("ciphertext"));
	assert!(!dto.to_string().contains("password"));
}

#[tokio::test]
async fn p13_inert_reconstruction_can_configure_an_unverified_source_without_running_a_mutating_probe() {
	let (db, _, bucket, profile, _) = super::cache::legacy().await;
	db.pool.get().await.unwrap().execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,'versioning_disabled','GetBucketVersioning',ARRAY['configuration_read'],'policy',0)", &[&bucket]).await.unwrap();
	let source = Uuid::new_v4();
	db.pool.get().await.unwrap().execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id) VALUES($1,'https://localhost:1','https://localhost:1','inert-secondary','r1','path',$2)", &[&source,&profile]).await.unwrap();
	let mut config = Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap()).unwrap();
	config.replication.enabled = false;
	let config = config.validate(CommandKind::Serve).unwrap();
	let state = Management::new(&config, db.pool.clone()).await.unwrap();
	let admin = session(&db, true).await;
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let router = s3_hydra::management::router(state.clone());
	let task = tokio::spawn(async move {
		axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap();
	});
	let _stop = Stop(task.abort_handle());
	let path = format!("/buckets/{bucket}/sources");
	let body = json!({"sourceId":source,"readPriority":1,"observeExternal":false});
	let (_, dto) = call((address, &state), "GET", &format!("/buckets/{bucket}"), json!({}), &admin, None, Uuid::new_v4()).await;
	let revision = dto["revision"].as_str().unwrap();
	assert_eq!(
		call((address, &state), "POST", &path, body.clone(), &admin, Some(revision), Uuid::new_v4())
			.await
			.0,
		409,
		"ordinary admission still requires verified basic I/O"
	);
	s3_hydra::recovery::reconstruction::arm(&config, &db.pool).await.unwrap();
	let diagnostic = Uuid::new_v4();
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"INSERT INTO source_operation(id,source_id,kind,state) VALUES($1,$2,'source_create','running')",
			&[&diagnostic, &source],
		)
		.await
		.unwrap();
	s3_hydra::sources::recovery::operation(&state, source, diagnostic).await.unwrap();
	assert!(
		!db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT started FROM source_operation WHERE id=$1", &[&diagnostic])
			.await
			.unwrap()
			.get::<_, bool>(0),
		"inert setup must pause a diagnostic before it becomes an interrupted probe"
	);
	let key = Uuid::new_v4();
	let (status, result) = call((address, &state), "POST", &path, body.clone(), &admin, Some(revision), key).await;
	assert_eq!(status, 202, "inert setup must be possible before any mutating probe: {result}");
	let (status, retry) = call((address, &state), "POST", &path, body, &admin, Some(revision), key).await;
	assert_eq!(status, 202);
	assert_eq!(result["id"], retry["id"]);
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT applied_state FROM bucket_source WHERE source_id=$1", &[&source])
			.await
			.unwrap()
			.get::<_, String>(0),
		"initializing"
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM capability_evidence WHERE source_id=$1 AND feature='basic'", &[&source])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"configuration is not fabricated compatibility evidence"
	);
	assert_eq!(c.query_one("SELECT count(*) FROM probe_run", &[]).await.unwrap().get::<_, i64>(0), 0);
	assert!(!c.query_one("SELECT hydra.native_work_enabled()", &[]).await.unwrap().get::<_, bool>(0));
}
#[tokio::test]
async fn p13_snapshot_status_revisions_and_page_cursors_do_not_hide_changes() {
	let db = Database::fresh(true).await;
	let config = Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap())
		.unwrap()
		.validate(CommandKind::Serve)
		.unwrap();
	let state = Management::new(&config, db.pool.clone()).await.unwrap();
	let reader = session(&db, false).await;
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let router = s3_hydra::management::router(state.clone());
	let task = tokio::spawn(async move {
		axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap();
	});
	let _stop = Stop(task.abort_handle());
	let first = Uuid::from_u128(1);
	for id in [first, Uuid::from_u128(2)] {
		db.pool.get().await.unwrap().execute("INSERT INTO hydra.snapshot_manifest(id,site_id,epoch,barrier,schema_version,chunks,protected_frontier,lifecycle,retained_bytes,source_generation) VALUES($1,$2,$3,0,1,'{}','{}','complete',10,1)", &[&id,&db.context.site,&Uuid::new_v4()]).await.unwrap();
	}
	let (status, page) = call((address, &state), "GET", "/snapshots?pageSize=1", json!({}), &reader, None, Uuid::new_v4()).await;
	assert_eq!(status, 200);
	assert!(page["collectionRevision"].as_str().is_some_and(|v| !v.is_empty()));
	let (_, gc_before) = call((address, &state), "GET", "/recovery/compaction", json!({}), &reader, None, Uuid::new_v4()).await;
	let path = format!("/snapshots/{first}");
	let (_, before) = call((address, &state), "GET", &path, json!({}), &reader, None, Uuid::new_v4()).await;
	db.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE hydra.snapshot_manifest SET retained_bytes=11 WHERE id=$1", &[&first])
		.await
		.unwrap();
	let (_, after) = call((address, &state), "GET", &path, json!({}), &reader, None, Uuid::new_v4()).await;
	assert_ne!(before["revision"], after["revision"], "status ETag must change with the public representation");
	let (_, gc_after) = call((address, &state), "GET", "/recovery/compaction", json!({}), &reader, None, Uuid::new_v4()).await;
	assert_ne!(
		gc_before["revision"], gc_after["revision"],
		"GC status revision must describe the current counters"
	);
	let path = format!("/snapshots?pageSize=1&cursor={}", page["nextCursor"].as_str().unwrap());
	assert_eq!(
		call((address, &state), "GET", &path, json!({}), &reader, None, Uuid::new_v4()).await.0,
		409,
		"a status change invalidates the previous collection cursor"
	);
}
#[tokio::test]
async fn p13_management_lock_does_not_invert_the_projection_switch_fence() {
	let db = Database::fresh(true).await;
	let source = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap();
	let config = Config::parse(&source).unwrap().validate(CommandKind::Serve).unwrap();
	let state = Management::new(&config, db.pool.clone()).await.unwrap();
	let admin = session(&db, true).await;
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let router = s3_hydra::management::router(state.clone());
	let server = tokio::spawn(async move {
		axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap();
	});
	let _stop = Stop(server.abort_handle());
	let mut owner = db.owner.get().await.unwrap();
	let tx = owner.transaction().await.unwrap();
	tx.query_one("SELECT pg_advisory_xact_lock(3829910763)", &[]).await.unwrap();
	let copy = state.clone();
	let remote = db.secondary;
	let pending = tokio::spawn(async move {
		call(
			(address, &copy),
			"POST",
			"/snapshots",
			json!({"recipientSiteId":remote,"reason":"switch lock barrier"}),
			&admin,
			None,
			Uuid::new_v4(),
		)
		.await
	});
	tokio::time::timeout(std::time::Duration::from_secs(3), async {
		loop {
			let waiting: bool = tx
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND objid=3829910763::oid AND NOT granted)",
					&[],
				)
				.await
				.unwrap()
				.get(0);
			if waiting {
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await
	.expect("HTTP mutation must reach the deterministic switch barrier");
	let unsafe_upgrade: bool = tx.query_one("SELECT pg_try_advisory_xact_lock(3829910790)", &[]).await.unwrap().get(0);
	tx.rollback().await.unwrap();
	assert_eq!(pending.await.unwrap().0, 202);
	assert!(
		!unsafe_upgrade,
		"a writer already past checkout must hold the shared switch barrier before waiting for management"
	);
}
#[tokio::test]
async fn p13_recovery_management_enforces_roles_csrf_etag_and_idempotency() {
	let db = Database::fresh(true).await;
	let source = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap();
	let config = Config::parse(&source).unwrap().validate(CommandKind::Serve).unwrap();
	let state = Management::new(&config, db.pool.clone()).await.unwrap();
	let admin = session(&db, true).await;
	let readonly = session(&db, false).await;
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let router = s3_hydra::management::router(Arc::clone(&state));
	let task = tokio::spawn(async move {
		axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap();
	});
	let _stop = Stop(task.abort_handle());
	assert_eq!(
		call((address, &state), "GET", "/snapshots", json!({}), &readonly, None, Uuid::new_v4()).await.0,
		200,
		"safe summaries must be available to read-only"
	);
	let request = json!({"recipientSiteId":db.secondary,"reason":"owned local fixture snapshot"});
	let key = Uuid::new_v4();
	assert_eq!(
		call((address, &state), "POST", "/snapshots", request.clone(), &readonly, None, key).await.0,
		403
	);
	let (status, op) = call((address, &state), "POST", "/snapshots", request.clone(), &admin, None, key).await;
	assert_eq!(status, 202);
	assert_eq!(op["progress"]["completedCount"], "0");
	assert_eq!(op["progress"]["completedBytes"], "0");
	assert!(op["targets"].is_array());
	let (status, replay) = call((address, &state), "POST", "/snapshots", request, &admin, None, key).await;
	assert_eq!(status, 202);
	assert_eq!(op["id"], replay["id"]);
	assert_eq!(
		call(
			(address, &state),
			"POST",
			"/snapshots",
			json!({"recipientSiteId":db.secondary,"reason":"changed"}),
			&admin,
			None,
			key
		)
		.await
		.0,
		409
	);
	let (status, safe) = call(
		(address, &state),
		"GET",
		&format!("/operations/{}", op["id"].as_str().unwrap()),
		json!({}),
		&readonly,
		None,
		Uuid::new_v4(),
	)
	.await;
	assert_eq!(status, 200);
	assert_eq!(
		call((address, &state), "GET", "/recovery/compaction", json!({}), &readonly, None, Uuid::new_v4())
			.await
			.0,
		200
	);
	for forbidden in ["ciphertext", "password_hash", "secretAccessKey", "record_payloads"] {
		assert!(!safe.to_string().contains(forbidden));
	}
	let path = format!("/sites/{}/rejoin", db.secondary);
	let (status, options) = call((address, &state), "GET", &path, json!({}), &readonly, None, Uuid::new_v4()).await;
	assert_eq!(status, 200);
	let body = json!({"choice":"snapshot","siteRevision":options["siteRevision"],"reason":"owned intact PG recovery"});
	assert_eq!(call((address, &state), "POST", &path, body.clone(), &admin, None, Uuid::new_v4()).await.0, 428);
	assert_eq!(
		call((address, &state), "POST", &path, body.clone(), &admin, Some("stale"), Uuid::new_v4())
			.await
			.0,
		412
	);
	let mut invalid = Session {
		cookie: admin.cookie.clone(),
		csrf: "invalid".into(),
	};
	assert_eq!(
		call(
			(address, &state),
			"POST",
			&path,
			body.clone(),
			&invalid,
			options["siteRevision"].as_str(),
			Uuid::new_v4()
		)
		.await
		.0,
		403
	);
	invalid.csrf = admin.csrf.clone();
	assert_eq!(
		call(
			(address, &state),
			"POST",
			&path,
			body,
			&invalid,
			options["siteRevision"].as_str(),
			Uuid::new_v4()
		)
		.await
		.0,
		202
	);
}
