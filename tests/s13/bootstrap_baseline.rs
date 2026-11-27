use super::cache;
use prost::Message;
use s3_hydra::{
	management::Management,
	objects::{
		model::{PayloadFacts, Properties, VerifiedReplica},
		state,
	},
	recovery::{bootstrap, snapshot, worker::Worker},
	replication as p,
	runtime::config::{CommandKind, Config},
};
use std::sync::Arc;
use uuid::Uuid;

#[tokio::test]
async fn p13_accumulated_baseline_preserves_object_clock_ids_properties_and_restarts_without_native_work() {
	let (db, old_service, bucket, _, sources) = cache::legacy().await;
	let facts = PayloadFacts {
		size: 3,
		sha256: vec![13; 32],
		etag: "\"legacy\"".into(),
		properties: Properties {
			content_type: Some("image/jpeg".into()),
			metadata: std::collections::HashMap::from([("legacy".into(), "yes".into())]),
			..Default::default()
		},
	};
	let lease = state::prepare(&old_service, bucket, "фото + %.jpg", [7; 32]).await.unwrap();
	let attempt = state::attempt(&old_service, &lease, &sources[0]).await.unwrap();
	state::ready(&old_service, attempt, &facts, &Default::default()).await.unwrap();
	state::phase(&old_service, attempt, "publish_dispatched", None).await.unwrap();
	let copy = VerifiedReplica {
		verification_token: None,
		attempt,
		source: sources[0].id,
		native_version: None,
		native_etag: "\"legacy-native\"".into(),
		config_generation: sources[0].config,
		credential_generation: sources[0].credential,
	};
	state::completed(&old_service, &lease, &facts, &copy).await.unwrap();
	let object = state::commit_verified(&old_service, &lease, &facts, &copy).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let original = c
		.query_one(
			"SELECT COALESCE((clock).utc_ms,(extract(epoch FROM logical_last_modified)*1000000)::bigint/1000),COALESCE((clock).action_id,id),(extract(epoch FROM logical_last_modified)*1000000)::bigint,origin_site FROM object_revision WHERE id=$1",
			&[&object.revision],
		)
		.await
		.unwrap();
	drop(c);
	let text = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap();
	let mut config = Config::parse(&text).unwrap();
	config.database.recovery_epoch = 1;
	let config = config.validate(CommandKind::Serve).unwrap();
	let operation = bootstrap::arm(&config, &db.pool).await.unwrap();
	let mut done = false;
	for _ in 0..100 {
		// Recreate the worker at each bounded page: no in-memory scan position.
		let worker = Worker {
			management: Management::new(&config, db.pool.clone()).await.unwrap(),
			objects: None,
			peer: None,
			memory: Arc::new(tokio::sync::Semaphore::new(32 * 1024 * 1024)),
			instance: Uuid::new_v4(),
		};
		worker.pending().await.expect("baseline is metadata-only and resumable");
		let c = db.pool.get().await.unwrap();
		let phase: String = c
			.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get(0);
		if phase == "complete" {
			done = true;
			break;
		}
	}
	assert!(done, "paged baseline completes");
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM mutation_attempt", &[]).await.unwrap().get::<_, i64>(0),
		1,
		"bootstrap never dispatches native object work"
	);
	let row = c.query_one("SELECT snapshot_id,phase FROM hydra.peer_bootstrap_state", &[]).await.unwrap();
	assert_eq!(row.get::<_, String>(1), "complete");
	let snapshot: Uuid = row.get(0);
	drop(c);
	let mut found = false;
	let mut cipher = false;
	for number in 0..100 {
		let Some(chunk) = snapshot::read_chunk(&db.pool, snapshot, number).await.unwrap() else {
			break;
		};
		for (header, bytes) in chunk.header_payloads.iter().zip(&chunk.record_payloads) {
			let h = p::SnapshotRecordHeader::decode(header.as_slice()).unwrap();
			if h.record_type != 1 {
				continue;
			}
			let payload = p::EventPayload::decode(bytes.as_slice()).unwrap();
			if let Some(p::event_payload::Record::ObjectCommit(v)) = payload.record {
				if v.revision_id == object.revision.as_bytes() {
					let clock = v.commit_clock.unwrap();
					assert_eq!(clock.utc_ms, original.get::<_, i64>(0), "bootstrap is not a new PUT clock");
					assert_eq!(clock.action_id, original.get::<_, Uuid>(1).as_bytes());
					assert_eq!(v.logical_last_modified_us, original.get::<_, i64>(2));
					assert_eq!(v.object_key, "фото + %.jpg".as_bytes());
					assert_eq!(v.payload_sha256, facts.sha256);
					assert_eq!(
						v.origin_site_id,
						original.get::<_, Option<Uuid>>(3).map(|id| id.as_bytes().to_vec()).unwrap_or_default()
					);
					found = true;
				}
			} else if let Some(p::event_payload::Record::ConfigMutation(v)) = payload.record
				&& matches!(v.value, Some(p::config_mutation::Value::SensitiveValue(_)))
			{
				cipher = true;
			}
		}
	}
	assert!(found, "existing object fact is in the baseline with original IDs/clock");
	assert!(cipher, "existing provider credentials must be represented by encrypted facts");
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM object_revision WHERE id=$1 AND metadata=$2",
				&[&object.revision, &serde_json::to_value(&facts.properties).unwrap()]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	let peer = super::pair::Peer::fresh(&db).await;
	let manifest = snapshot::export(
		&db.pool,
		&snapshot::ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: peer.context.site,
			worker: Uuid::new_v4(),
			limits: snapshot::Limits::default(),
		},
	)
	.await
	.unwrap();
	let import = snapshot::import::Import::begin(
		&peer.pool,
		&snapshot::import::ImportRequest {
			context: peer.context,
			donor: db.context.site,
			operation: Uuid::new_v4(),
			worker: Uuid::new_v4(),
			limits: snapshot::Limits::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	let export_id = Uuid::from_slice(&manifest.snapshot_id).unwrap();
	for n in 0..manifest.total_chunks {
		import
			.accept(&peer.pool, &snapshot::read_chunk(&db.pool, export_id, n).await.unwrap().unwrap())
			.await
			.unwrap();
	}
	import.finish(&peer.pool, &db.keyring).await.unwrap();
	let candidate = s3_hydra::state::projection::Candidate::begin(&peer.pool, 1, Uuid::new_v4(), Uuid::new_v4())
		.await
		.unwrap();
	candidate.clone_local(&peer.pool).await.unwrap();
	s3_hydra::recovery::merge::prepare(&peer.pool, peer.context, &db.keyring, &candidate, import.id)
		.await
		.expect("accumulated baseline is usable by a fresh peer");
	s3_hydra::recovery::overlay::activate(&peer.pool, peer.context, &db.keyring, &candidate)
		.await
		.unwrap();
	let c = peer.pool.get().await.unwrap();
	let row = c.query_one("SELECT h.head_revision_id,r.metadata,r.logical_etag,r.sha256,(extract(epoch FROM r.logical_last_modified)*1000000)::bigint FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2", &[&bucket,&"фото + %.jpg".as_bytes()]).await.unwrap();
	assert_eq!(row.get::<_, Uuid>(0), object.revision);
	assert_eq!(row.get::<_, serde_json::Value>(1), serde_json::to_value(&facts.properties).unwrap());
	assert_eq!(row.get::<_, String>(2), facts.etag);
	assert_eq!(row.get::<_, Vec<u8>>(3), facts.sha256);
	assert_eq!(row.get::<_, i64>(4), original.get::<_, i64>(2));
}
