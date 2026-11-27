use super::support::Database;
use s3_hydra::{
	replication::{self as p, identity, service::Service},
	runtime::config::Config,
	state,
};
use std::{process::Stdio, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

#[tokio::test]
async fn p11_server_deadline_releases_slow_authenticated_bodies() {
	let db = Database::fresh(true).await;
	let path = std::path::PathBuf::from(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap());
	let dir = path.parent().unwrap();
	let config = Config::parse(&std::fs::read_to_string(&path).unwrap()).unwrap();
	let guard = state::recovery::Guard::new(db.context.installation, db.context.site, 0);
	guard.observe(true).unwrap();
	let mut service = Service {
		context: db.context,
		config: config.replication.peer,
		pool: db.pool.clone(),
		absence: Duration::from_secs(14 * 86400),
		recovery: guard,
		keyring: db.keyring.clone(),
	};
	service.config.rpc_timeout = Duration::from_millis(500); // Test-only deadline; production default remains5s.
	let gate = identity::Gate::new(db.context, &service.config);
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let port = listener.local_addr().unwrap().port();
	let (stop, rx) = tokio::sync::watch::channel(false);
	let server = tokio::spawn(p::service::serve(listener, service, gate.clone(), rx));
	let secondary = Config::parse(&std::fs::read_to_string(dir.join("hydra-2.json")).unwrap()).unwrap();
	let name = <p::replication_server::ReplicationServer<Service> as tonic::server::NamedService>::NAME;
	let input = serde_json::json!({"port":port,"dns":identity::dns(db.context.installation,db.context.site),"ca":dir.join("private/ca.crt"),"cert":secondary.replication.peer.cert_path,"key":secondary.replication.peer.key_path,"site":db.secondary,"path":format!("/{name}/Hello")});
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p11-slow-rpc.ts")
		.env("HYDRA_P11_SLOW_RPC_CONFIG", input.to_string())
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::null())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
	assert_eq!(
		tokio::time::timeout(Duration::from_secs(4), lines.next_line())
			.await
			.unwrap()
			.unwrap()
			.as_deref(),
		Some("ready")
	);
	let admitted = tokio::time::timeout(Duration::from_secs(2), async {
		while gate.rpc.available_permits() != 0 {
			tokio::task::yield_now().await;
		}
	})
	.await;
	assert!(admitted.is_ok(), "both authenticated partial requests must reach the admission guard");
	let released = tokio::time::timeout(Duration::from_secs(2), async {
		while gate.rpc.available_permits() != 2 {
			tokio::task::yield_now().await;
		}
	})
	.await;
	// Release the helper even on a RED assertion; no foreign process is signalled.
	child.stdin.as_mut().unwrap().write_all(b"release\n").await.unwrap();
	assert!(child.wait().await.unwrap().success());
	stop.send(true).unwrap();
	tokio::time::timeout(Duration::from_secs(3), server).await.unwrap().unwrap().unwrap();
	assert!(released.is_ok(), "server deadline must release permits without grpc-timeout or client EOF");
	assert_eq!(gate.memory.available_permits(), 33554432);
}
