use super::support::Database;
use s3_hydra::{
	replication::{self as p, connector, service::Service},
	runtime::config::Config,
	state,
};
use std::time::Duration;
use tonic::{Request, Status};
use uuid::Uuid;

fn request<T>(site: Uuid, body: T) -> Request<T> {
	let mut value = Request::new(body);
	value.metadata_mut().insert("x-s3-hydra-site-id", site.to_string().parse().unwrap());
	value.set_timeout(Duration::from_secs(5));
	value
}
fn error<T>(result: Result<T, Status>) -> Option<Status> {
	result.err()
}

#[tokio::test]
async fn p13_retired_identity_is_denied_on_every_rpc_even_on_an_existing_mtls_connection() {
	let db = Database::fresh(true).await;
	let server = super::peer_server::Server::start(&db).await;
	let path = std::path::PathBuf::from(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap());
	let config = Config::parse(&std::fs::read_to_string(path.parent().unwrap().join("hydra-2.json")).unwrap()).unwrap();
	let guard = state::recovery::Guard::new(db.context.installation, db.secondary, 0);
	guard.observe(true).unwrap();
	let service = Service {
		context: p::journal::Context {
			site: db.secondary,
			..db.context
		},
		config: config.replication.peer,
		pool: db.pool.clone(),
		absence: Duration::from_secs(14 * 86400),
		recovery: guard,
		keyring: db.keyring.clone(),
	};
	let mut client = connector::connect(&service, &server.target).await.unwrap();
	let epoch = Uuid::new_v4();
	let hello = p::HelloRequest {
		installation_id: db.context.installation.as_bytes().to_vec(),
		site_id: db.secondary.as_bytes().to_vec(),
		min_protocol_version: 3,
		max_protocol_version: 3,
		journal_epoch: epoch.as_bytes().to_vec(),
		last_received_sequence: 0,
	};
	client
		.hello(request(db.secondary, hello.clone()))
		.await
		.expect("the same connection must be authenticated and admitted before retirement");
	db.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE site SET deleted=true WHERE id=$1", &[&db.secondary])
		.await
		.unwrap();
	let results = [
		("Hello", error(client.hello(request(db.secondary, hello)).await)),
		(
			"Heartbeat",
			error(
				client
					.heartbeat(request(
						db.secondary,
						p::HeartbeatRequest {
							installation_id: db.context.installation.as_bytes().to_vec(),
							sender_site_id: db.secondary.as_bytes().to_vec(),
							journal_epoch: epoch.as_bytes().to_vec(),
							..Default::default()
						},
					))
					.await,
			),
		),
		(
			"NotifyInFlight",
			error(client.notify_in_flight(request(db.secondary, p::InFlightNotice::default())).await),
		),
		("PushBatch", error(client.push_batch(request(db.secondary, p::EventBatch::default())).await)),
		(
			"PullJournal",
			error(client.pull_journal(request(db.secondary, p::JournalRequest::default())).await),
		),
		(
			"GetSnapshotManifest",
			error(client.get_snapshot_manifest(request(db.secondary, p::SnapshotRequest::default())).await),
		),
		(
			"ReadSnapshot",
			error(client.read_snapshot(request(db.secondary, p::SnapshotReadRequest::default())).await),
		),
		(
			"RecoveryControl",
			error(client.recovery_control(request(db.secondary, p::RecoveryControlRequest::default())).await),
		),
	];
	server.close().await;
	for (name, result) in results {
		let status = result.unwrap_or_else(|| panic!("{name} accepted a retired certificate identity"));
		assert_eq!(
			(status.code(), status.message()),
			(tonic::Code::PermissionDenied, "PEER_RETIRED"),
			"{name} must check active roster before dispatch"
		);
	}
}
