use prost::Message;
use s3_hydra::{
	recovery::snapshot::{self, ExportRequest, Limits},
	replication::{self as p, connector, identity, service::Service},
	runtime::config::{Config, PeerSite},
	state,
};
use std::{path::PathBuf, time::Duration};
use tonic::Request;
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
async fn p13_third_origin_mtls_fact_keeps_its_author_and_coverage_when_exported_by_another_site() {
	let (db, _, bucket, _, _) = super::cache::setup().await;
	let third = Uuid::parse_str("00000000-0000-4000-8000-000000000013").unwrap();
	let path = PathBuf::from(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap());
	let dir = path.parent().unwrap();
	let mut config = Config::parse(&std::fs::read_to_string(&path).unwrap()).unwrap();
	config.replication.peer.sites.push(PeerSite {
		id: third,
		name: "controlled-third".into(),
		endpoint: "https://localhost:31996".into(),
	});
	let c = db.pool.get().await.unwrap();
	c.execute("INSERT INTO site(id,name) VALUES($1,'controlled-third')", &[&third]).await.unwrap();
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&third])
		.await
		.unwrap();
	drop(c);
	let guard = state::recovery::Guard::new(db.context.installation, db.context.site, 0);
	guard.observe(true).unwrap();
	let service = Service {
		context: db.context,
		config: config.replication.peer,
		pool: db.pool.clone(),
		absence: Duration::from_secs(14 * 86400),
		recovery: guard,
		keyring: db.keyring.clone(),
	};
	let gate = identity::Gate::new(db.context, &service.config);
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let target = PeerSite {
		id: db.context.site,
		name: "snapshot-exporter".into(),
		endpoint: format!("https://localhost:{}", listener.local_addr().unwrap().port()),
	};
	let (stop, rx) = tokio::sync::watch::channel(false);
	let server = tokio::spawn(p::service::serve(listener, service.clone(), gate, rx));
	let _stop = Stop(server.abort_handle());
	let mut client_service = service.clone();
	client_service.context.site = third;
	client_service.config.cert_path = dir.join("private/peer-third.crt");
	client_service.config.key_path = dir.join("private/peer-third.key");
	let mut client = connector::connect(&client_service, &target).await.unwrap();
	let action = Uuid::new_v4();
	let clock = p::clock::next(third, action, None).unwrap();
	let epoch = Uuid::new_v4();
	let payload = p::EventPayload {
		record: Some(p::event_payload::Record::CapabilityRequirement(p::CapabilityRequirement {
			bucket_id: bucket.as_bytes().to_vec(),
			capability: "range".into(),
			operation: "GetObject".into(),
			required_evidence: vec!["functional_positive".into()],
			reason: "first_use".into(),
			first_seen_clock: Some(clock),
			..Default::default()
		})),
	};
	let mut event = p::JournalEvent {
		installation_id: db.context.installation.as_bytes().to_vec(),
		producer_site_id: third.as_bytes().to_vec(),
		journal_epoch: epoch.as_bytes().to_vec(),
		sequence: 1,
		event_id: action.as_bytes().to_vec(),
		schema_version: 3,
		min_reader_version: 3,
		payload_bytes: payload.encode_to_vec(),
		..Default::default()
	};
	event.envelope_sha256 = p::wire::envelope_hash(&event).unwrap();
	client
		.push_batch(request(
			third,
			p::EventBatch {
				events: vec![event.encode_to_vec()],
			},
		))
		.await
		.expect("an exact third-origin certificate authenticates its own producer");
	assert!(p::apply::pending_batch(&db.pool, db.context, &db.keyring).await.unwrap() > 0);
	let manifest = snapshot::export(
		&db.pool,
		&ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: db.secondary,
			worker: Uuid::new_v4(),
			limits: Limits::default(),
		},
	)
	.await
	.unwrap();
	assert!(
		manifest
			.origin_coverage
			.iter()
			.any(|c| c.producer_site_id == third.as_bytes() && c.journal_epoch == epoch.as_bytes() && c.applied_through == 1)
	);
	let mut found = false;
	for n in 0..manifest.total_chunks {
		let chunk = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), n)
			.await
			.unwrap()
			.unwrap();
		for raw in chunk.header_payloads {
			let h = p::SnapshotRecordHeader::decode(raw.as_slice()).unwrap();
			if h.identity == action.as_bytes() {
				assert_eq!(h.producer_site_id, third.as_bytes());
				assert!(h.source_applied);
				found = true;
			}
		}
	}
	assert!(found, "the exporter cannot impersonate the original producer");
	assert_eq!(
		client
			.heartbeat(request(db.secondary, p::HeartbeatRequest::default()))
			.await
			.unwrap_err()
			.code(),
		tonic::Code::Unauthenticated,
		"a third certificate cannot claim the second site's identity"
	);
	stop.send(true).unwrap();
	server.await.unwrap().unwrap();
}
