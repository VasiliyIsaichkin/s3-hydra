use super::support::{Database, evidence};
use s3_hydra::{
	replication::{self as p, connector, identity, service::Service},
	runtime::config::{Config, PeerSite},
	state::{self, StateError},
};
use std::time::Duration;
use tonic::{Code, Request};
use uuid::Uuid;

fn request<T>(site: Uuid, value: T) -> Request<T> {
	let mut r = Request::new(value);
	r.metadata_mut().insert("x-s3-hydra-site-id", site.to_string().parse().unwrap());
	r.set_timeout(Duration::from_secs(5));
	r
}
struct Stop(tokio::task::AbortHandle);
impl Drop for Stop {
	fn drop(&mut self) {
		self.0.abort();
	}
}

#[tokio::test]
async fn p11_mtls_rpc_limits_rotation_and_stale_leases() {
	let db = Database::fresh(true).await;
	let path = std::path::PathBuf::from(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap());
	let dir = path.parent().unwrap();
	let config = Config::parse(&std::fs::read_to_string(&path).unwrap()).unwrap();
	let guard = state::recovery::Guard::new(db.context.installation, db.context.site, 0);
	guard.observe(true).unwrap();
	let service = Service {
		context: db.context,
		config: config.replication.peer.clone(),
		pool: db.pool.clone(),
		absence: Duration::from_secs(14 * 86400),
		recovery: guard,
		keyring: db.keyring.clone(),
	};
	let gate = identity::Gate::new(db.context, &service.config);
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let remote = PeerSite {
		id: db.context.site,
		name: "primary".into(),
		endpoint: format!("https://localhost:{}", listener.local_addr().unwrap().port()),
	};
	let (stop, rx) = tokio::sync::watch::channel(false);
	let server = tokio::spawn(p::service::serve(listener, service.clone(), gate.clone(), rx));
	let _stop = Stop(server.abort_handle());
	let secondary = Config::parse(&std::fs::read_to_string(dir.join("hydra-2.json")).unwrap()).unwrap();
	let client_service = Service {
		context: p::journal::Context {
			site: db.secondary,
			..db.context
		},
		config: secondary.replication.peer,
		..service.clone()
	};
	let mut client = connector::connect(&client_service, &remote).await.unwrap();
	let epoch: Uuid = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT epoch FROM publication_state", &[])
		.await
		.unwrap()
		.get(0);
	let hello = p::HelloRequest {
		installation_id: db.context.installation.as_bytes().to_vec(),
		site_id: db.secondary.as_bytes().to_vec(),
		min_protocol_version: p::wire::PROTOCOL_VERSION,
		max_protocol_version: p::wire::PROTOCOL_VERSION,
		journal_epoch: epoch.as_bytes().to_vec(),
		last_received_sequence: 0,
	};
	let response = client.hello(request(db.secondary, hello.clone())).await.unwrap().into_inner();
	assert_eq!(response.site_id, db.context.site.as_bytes());
	assert_eq!(response.selected_protocol_version, p::wire::PROTOCOL_VERSION);
	evidence("T11-TLS:mutual-tls");
	let heartbeat = client
		.heartbeat(request(
			db.secondary,
			p::HeartbeatRequest {
				installation_id: db.context.installation.as_bytes().to_vec(),
				sender_site_id: db.secondary.as_bytes().to_vec(),
				journal_epoch: epoch.as_bytes().to_vec(),
				published_through: 0,
				..Default::default()
			},
		))
		.await
		.unwrap()
		.into_inner();
	assert_eq!(heartbeat.accepted_epoch, epoch.as_bytes());
	assert_eq!(heartbeat.durable_received_through, 0);
	{
		let shadow = client_service.clone();
		let hint_gate = identity::Gate::new(shadow.context, &shadow.config);
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let endpoint = PeerSite {
			id: db.secondary,
			name: "standby".into(),
			endpoint: format!("https://localhost:{}", listener.local_addr().unwrap().port()),
		};
		let (_stop, rx) = tokio::sync::watch::channel(false);
		let handle = tokio::spawn(p::service::serve(listener, shadow, hint_gate, rx));
		let _hint_stop = Stop(handle.abort_handle());
		let mut primary_client = connector::connect(&service, &endpoint).await.unwrap();
		let operation = Uuid::new_v4();
		let mut hint = p::InFlightNotice {
			site_id: db.context.site.as_bytes().to_vec(),
			operation_id: operation.as_bytes().to_vec(),
			bucket_id: Uuid::new_v4().as_bytes().to_vec(),
			object_key: b"hint.jpg".to_vec(),
			generation: 1,
			ttl_ms: 15000,
			policy_revision: Uuid::new_v4().as_bytes().to_vec(),
			..Default::default()
		};
		assert!(
			primary_client
				.notify_in_flight(request(db.context.site, hint.clone()))
				.await
				.unwrap()
				.into_inner()
				.accepted
		);
		assert_eq!(
			db.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT count(*) FROM peer_inflight WHERE operation_id=$1", &[&operation])
				.await
				.unwrap()
				.get::<_, i64>(0),
			1
		);
		hint.ttl_ms = 60001;
		assert_eq!(
			primary_client
				.notify_in_flight(request(db.context.site, hint.clone()))
				.await
				.unwrap_err()
				.code(),
			Code::InvalidArgument
		);
		hint.ttl_ms = 15000;
		hint.finished = true;
		primary_client.notify_in_flight(request(db.context.site, hint)).await.unwrap();
		assert_eq!(
			db.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT count(*) FROM peer_inflight WHERE operation_id=$1", &[&operation])
				.await
				.unwrap()
				.get::<_, i64>(0),
			0
		);
	}
	let mut impostor = hello.clone();
	impostor.site_id = db.context.site.as_bytes().to_vec();
	assert_eq!(client.hello(request(db.secondary, impostor)).await.unwrap_err().code(), Code::Unauthenticated);
	let mut wrong = client_service.clone();
	wrong.config.cert_path = service.config.cert_path.clone();
	wrong.config.key_path = service.config.key_path.clone();
	let mut wrong_client = connector::connect(&wrong, &remote).await.unwrap();
	assert_eq!(
		wrong_client.hello(request(db.secondary, hello.clone())).await.unwrap_err().code(),
		Code::Unauthenticated
	);
	evidence("T11-TLS:site-producer");
	wrong.config.cert_path = dir.join("private/peer-foreign-1.crt");
	wrong.config.key_path = dir.join("private/peer-foreign-1.key");
	let mut wrong_client = connector::connect(&wrong, &remote).await.unwrap();
	assert_eq!(
		wrong_client.hello(request(db.secondary, hello.clone())).await.unwrap_err().code(),
		Code::Unauthenticated
	);
	evidence("T11-TLS:installation-san");
	wrong.config.ca_cert_path = dir.join("private/wrong-ca.crt");
	assert!(connector::connect(&wrong, &remote).await.is_err());
	assert_eq!(
		client
			.get_snapshot_manifest(request(db.secondary, p::SnapshotRequest::default()))
			.await
			.unwrap_err()
			.code(),
		Code::Unimplemented
	);
	assert_eq!(
		client
			.read_snapshot(request(db.secondary, p::SnapshotReadRequest::default()))
			.await
			.unwrap_err()
			.code(),
		Code::Unimplemented
	);
	evidence("T11-TLS:snapshot-unimplemented");
	let occupied = gate.rpc.clone().acquire_many_owned(2).await.unwrap();
	assert_eq!(
		client.hello(request(db.secondary, hello.clone())).await.unwrap_err().code(),
		Code::ResourceExhausted
	);
	drop(occupied);
	assert_eq!(gate.memory.available_permits(), 33554432);
	client.hello(request(db.secondary, hello.clone())).await.unwrap();
	evidence("T11-TLS:bounded-rpc");
	let owner = Uuid::new_v4();
	let token = connector::claim(&db.pool, db.secondary, owner, Duration::from_secs(15)).await.unwrap().unwrap();
	db.owner
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE peer_state SET connector_until=clock_timestamp()-interval '1 second' WHERE remote_site_id=$1",
			&[&db.secondary],
		)
		.await
		.unwrap();
	let next = Uuid::new_v4();
	let next_token = connector::claim(&db.pool, db.secondary, next, Duration::from_secs(15)).await.unwrap().unwrap();
	assert!(next_token > token);
	assert!(matches!(
		connector::ack(&db.pool, db.secondary, owner, token, epoch, 0, 0).await,
		Err(StateError::StaleLease)
	));
	connector::ack(&db.pool, db.secondary, next, next_token, epoch, 0, 0).await.unwrap();
	evidence("T11-TLS:connector-token");
	stop.send(true).unwrap();
	tokio::time::timeout(Duration::from_secs(6), server).await.unwrap().unwrap().unwrap();
	// Deploy the overlap bundle first, then a new server identity, then the new
	// client. Both old/new clients work during overlap; no custom TLS hot reload.
	let mut rotated = service;
	rotated.config.ca_cert_path = dir.join("private/peer-trust.crt");
	rotated.config.cert_path = dir.join("private/peer-next-0.crt");
	rotated.config.key_path = dir.join("private/peer-next-0.key");
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let remote = PeerSite {
		endpoint: format!("https://localhost:{}", listener.local_addr().unwrap().port()),
		..remote
	};
	let (stop, rx) = tokio::sync::watch::channel(false);
	let server = tokio::spawn(p::service::serve(listener, rotated, gate, rx));
	let _rotated = Stop(server.abort_handle());
	let mut old = client_service;
	old.config.ca_cert_path = dir.join("private/peer-trust.crt");
	let mut client = connector::connect(&old, &remote).await.unwrap();
	client.hello(request(db.secondary, hello.clone())).await.unwrap();
	old.config.cert_path = dir.join("private/peer-next-1.crt");
	old.config.key_path = dir.join("private/peer-next-1.key");
	let mut client = connector::connect(&old, &remote).await.unwrap();
	client.hello(request(db.secondary, hello)).await.unwrap();
	evidence("T11-TLS:rotation");
	stop.send(true).unwrap();
	tokio::time::timeout(Duration::from_secs(6), server).await.unwrap().unwrap().unwrap();
}
