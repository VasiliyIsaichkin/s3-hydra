use super::{pair::Peer, support::Database};
use s3_hydra::{
	management::Management,
	recovery::{
		merge, overlay,
		snapshot::{
			self,
			import::{Import, ImportRequest},
		},
		worker::Worker,
	},
	replication as p,
	runtime::config::{CommandKind, Config, PeerSite},
	security::KeyRing,
	state::{migrations, projection::Candidate},
};
use secrecy::{ExposeSecret, SecretString};
use std::sync::Arc;
use uuid::Uuid;

async fn transfer(db: &Database, peer: &Peer) -> (Candidate, Uuid) {
	let manifest = snapshot::export(
		&db.pool,
		&snapshot::ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: peer.context.site,
			worker: Uuid::new_v4(),
			limits: Default::default(),
		},
	)
	.await
	.unwrap();
	let operation = Uuid::new_v4();
	let import = Import::begin(
		&peer.pool,
		&ImportRequest {
			context: peer.context,
			donor: db.context.site,
			operation,
			worker: Uuid::new_v4(),
			limits: Default::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	for n in 0..manifest.total_chunks {
		let chunk = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), n)
			.await
			.unwrap()
			.unwrap();
		import.accept(&peer.pool, &chunk).await.unwrap();
	}
	import.finish(&peer.pool, &db.keyring).await.unwrap();
	let candidate = Candidate::begin(&peer.pool, 1, operation, Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&peer.pool).await.unwrap();
	(candidate, import.id)
}

#[tokio::test]
async fn p13_explicit_migrate_adds_roster_without_reviving_or_overwriting_existing_sites() {
	let db = Database::fresh(true).await;
	let mut config = Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap()).unwrap();
	let added = Uuid::new_v4();
	config.replication.peer.sites.push(PeerSite {
		id: added,
		name: "joined-roster-c".into(),
		endpoint: "https://localhost:31998".into(),
	});
	let c = db.pool.get().await.unwrap();
	c.execute("UPDATE site SET deleted=true,name='retired-name-preserved' WHERE id=$1", &[&db.secondary])
		.await
		.unwrap();
	drop(c);
	let migration = config.validate(CommandKind::Migrate).unwrap();
	migrations::migrate(&migration).await.unwrap();
	migrations::migrate(&migration).await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM peer_state WHERE remote_site_id=$1", &[&added])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1,
		"explicit migrate admits configured peer exactly once"
	);
	assert!(
		c.query_one("SELECT deleted AND name='retired-name-preserved' FROM site WHERE id=$1", &[&db.secondary])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
}

#[tokio::test]
async fn p13_failed_empty_export_releases_the_base_pin_after_mvcc_is_lost() {
	let db = Database::fresh(true).await;
	let base = snapshot::export(
		&db.pool,
		&snapshot::ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: db.secondary,
			worker: Uuid::new_v4(),
			limits: Default::default(),
		},
	)
	.await
	.unwrap();
	let base = Uuid::from_slice(&base.snapshot_id).unwrap();
	let lost = Uuid::new_v4();
	let c = db.pool.get().await.unwrap();
	c.execute("INSERT INTO hydra.snapshot_manifest(id,site_id,epoch,barrier,schema_version,chunks,protected_frontier,lifecycle,direction,owner_instance,lease_token,lease_until,source_generation,format_version) SELECT $1,$2,epoch,0,3,'{}','{}','building','export',$3,1,clock_timestamp()-interval '1 second',1,2 FROM publication_state", &[&lost,&db.context.site,&Uuid::new_v4()]).await.unwrap();
	c.execute(
		"INSERT INTO hydra.snapshot_pin(snapshot_id,kind,pin_id) VALUES($1,'export_base',$2)",
		&[&base, &lost],
	)
	.await
	.unwrap();
	drop(c);
	snapshot::maintenance::step(&db.pool).await.unwrap();
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM hydra.snapshot_pin WHERE pin_id=$1", &[&lost])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"an empty failed export cannot pin a superseded base forever"
	);
}

#[tokio::test]
async fn p13_fresh_identity_restores_retired_origin_history_without_reusing_its_ordinal_or_epoch() {
	let db = Database::fresh(true).await;
	let old = Peer::fresh(&db).await;
	assign(&old.pool, old.context, db.secondary).await;
	let user = Uuid::new_v4();
	let phc = s3_hydra::password::Passwords
		.hash(SecretString::from("P13-retired-history-password-canary-long"))
		.await
		.unwrap();
	let mut c = old.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO ui_user(id,normalized_login,role,state) VALUES($1,'retired-origin-admin','full_access','active')",
		&[&user],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
		&[&user, &phc.expose_secret()],
	)
	.await
	.unwrap();
	p::config::capture(&tx, &db.keyring, "users", user, Uuid::new_v4()).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	while !p::journal::publish(&old.pool, 100).await.unwrap().is_empty() {}
	let epoch: Uuid = old
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT epoch FROM publication_state", &[])
		.await
		.unwrap()
		.get(0);
	let batch = p::journal::pull(&old.pool, epoch, 0, 100, p::wire::MAX_MESSAGE - 16).await.unwrap();
	let Some(p::journal_result::Result::Batch(batch)) = batch.result else {
		panic!("source history missing")
	};
	p::receive::accept(&db.pool, db.context, db.secondary, &batch, std::time::Duration::from_secs(14 * 86400))
		.await
		.unwrap();
	assert!(p::apply::pending_batch(&db.pool, db.context, &db.keyring).await.unwrap() > 0);
	assign(&db.pool, db.context, db.context.site).await;
	db.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE site SET deleted=true WHERE id=$1", &[&db.secondary])
		.await
		.unwrap();
	drop(old);
	let replacement = Uuid::new_v4();
	let peer = Peer::fresh_as(&db, replacement).await;
	let (candidate, import) = transfer(&db, &peer).await;
	merge::prepare(&peer.pool, peer.context, &db.keyring, &candidate, import)
		.await
		.expect("accepted history remains valid after its author site is retired");
	overlay::activate(&peer.pool, peer.context, &db.keyring, &candidate).await.unwrap();
	let mut c = peer.pool.get().await.unwrap();
	assert!(
		c.query_one("SELECT deleted FROM site WHERE id=$1", &[&db.secondary])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	assert_eq!(
		c.query_one("SELECT password_hash FROM local_credential WHERE user_id=$1", &[&user])
			.await
			.unwrap()
			.get::<_, String>(0),
		phc.expose_secret()
	);
	assert_ne!(c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get::<_, Uuid>(0), epoch);
	let tx = c.transaction().await.unwrap();
	tx.execute("UPDATE ui_user SET display_name='replacement administrator' WHERE id=$1", &[&user])
		.await
		.unwrap();
	p::config::capture(&tx, &db.keyring, "users", user, Uuid::new_v4()).await.unwrap();
	assert!(
		tx.query_one("SELECT NOT EXISTS(SELECT 1 FROM outbox_event WHERE producer_site<>$1)", &[&replacement])
			.await
			.unwrap()
			.get::<_, bool>(0),
		"the replacement never impersonates the retired producer"
	);
	assert_eq!(
		tx.query_one("SELECT ordinal FROM management_frontier WHERE producer_site=$1", &[&replacement])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	tx.commit().await.unwrap();
}

async fn assign(pool: &s3_hydra::state::database::Pool, context: p::journal::Context, site: Uuid) {
	let id = Uuid::new_v4();
	let clock = p::clock::next(context.site, id, None).unwrap();
	let value = p::PrimaryChange {
		action_id: id.as_bytes().to_vec(),
		primary_site_id: site.as_bytes().to_vec(),
		clock: Some(clock.clone()),
	};
	let mut c = pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	p::primary::apply(&tx, &value).await.unwrap();
	p::journal::append(
		&tx,
		context,
		id,
		id,
		"primary_change",
		&p::EventPayload {
			record: Some(p::event_payload::Record::PrimaryChange(value)),
		},
		&clock,
		None,
	)
	.await
	.unwrap();
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p13_pending_snapshot_fact_retries_after_activation_without_raw_envelope_or_echo() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let epoch = Uuid::new_v4();
	let action = Uuid::new_v4();
	let (mut payload, _) = db.payload(action);
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut payload.record {
		v.bucket_id = bucket.as_bytes().to_vec();
		v.first_seen_clock = Some(p::clock::next(db.secondary, action, None).unwrap());
	}
	use prost::Message;
	let mut event = p::JournalEvent {
		installation_id: db.context.installation.as_bytes().to_vec(),
		producer_site_id: db.secondary.as_bytes().to_vec(),
		journal_epoch: epoch.as_bytes().to_vec(),
		sequence: 1,
		event_id: action.as_bytes().to_vec(),
		schema_version: 3,
		min_reader_version: 3,
		payload_bytes: payload.encode_to_vec(),
		..Default::default()
	};
	event.envelope_sha256 = p::wire::envelope_hash(&event).unwrap();
	p::receive::accept(
		&db.pool,
		db.context,
		db.secondary,
		&p::EventBatch {
			events: vec![event.encode_to_vec()],
		},
		std::time::Duration::from_secs(14 * 86400),
	)
	.await
	.unwrap();
	p::apply::pending_batch(&db.pool, db.context, &db.keyring).await.unwrap();
	let peer = Peer::fresh(&db).await;
	let (candidate, import) = transfer(&db, &peer).await;
	merge::prepare(&peer.pool, peer.context, &db.keyring, &candidate, import).await.unwrap();
	s3_hydra::recovery::frontier::install(&peer.pool, peer.context, &candidate, import)
		.await
		.unwrap();
	overlay::activate(&peer.pool, peer.context, &db.keyring, &candidate).await.unwrap();
	peer.pool
		.get()
		.await
		.unwrap()
		.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'dependency-arrived')", &[&bucket])
		.await
		.unwrap();
	// Advance this durable retry deadline after the dependency arrives; no sleep
	// is used to pretend that the normal 30-second retry interval has elapsed.
	peer.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE hydra.snapshot_projection_record SET retry_at=clock_timestamp() WHERE event_id=$1",
			&[&action],
		)
		.await
		.unwrap();
	let worker = Worker {
		management: Management::new(&peer.config, peer.pool.clone()).await.unwrap(),
		objects: None,
		peer: None,
		memory: Arc::new(tokio::sync::Semaphore::new(32 * 1024 * 1024)),
		instance: Uuid::new_v4(),
	};
	worker.pending().await.unwrap();
	let c = peer.pool.get().await.unwrap();
	assert_eq!(
		c.query_one(
			"SELECT state FROM hydra.snapshot_projection_record WHERE generation=$1 AND event_id=$2",
			&[&candidate.generation, &action]
		)
		.await
		.unwrap()
		.get::<_, String>(0),
		"applied",
		"private pending fact must become effective once its dependency exists"
	);
	assert_eq!(c.query_one("SELECT count(*) FROM inbox_event", &[]).await.unwrap().get::<_, i64>(0), 0);
	assert_eq!(
		c.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get::<_, i64>(0),
		0,
		"applying received snapshot creates no echo"
	);
}

#[tokio::test]
async fn p13_unapplied_replica_fact_with_deferred_fk_remains_pending_instead_of_aborting_a_snapshot_page() {
	use prost::Message;
	let db = Database::fresh(true).await;
	let action = Uuid::new_v4();
	let epoch = Uuid::new_v4();
	let payload = p::EventPayload {
		record: Some(p::event_payload::Record::ReplicaUpdate(p::ReplicaUpdate {
			revision_id: Uuid::new_v4().as_bytes().to_vec(),
			source_id: Uuid::new_v4().as_bytes().to_vec(),
			logical_version_id: Uuid::new_v4().as_bytes().to_vec(),
			generation: 1,
			state: p::ReplicaState::ReplicaMissing as i32,
			clock: Some(p::clock::next(db.secondary, action, None).unwrap()),
			..Default::default()
		})),
	};
	let mut event = p::JournalEvent {
		installation_id: db.context.installation.as_bytes().to_vec(),
		producer_site_id: db.secondary.as_bytes().to_vec(),
		journal_epoch: epoch.as_bytes().to_vec(),
		sequence: 1,
		event_id: action.as_bytes().to_vec(),
		schema_version: 3,
		min_reader_version: 3,
		payload_bytes: payload.encode_to_vec(),
		..Default::default()
	};
	event.envelope_sha256 = p::wire::envelope_hash(&event).unwrap();
	p::receive::accept(
		&db.pool,
		db.context,
		db.secondary,
		&p::EventBatch {
			events: vec![event.encode_to_vec()],
		},
		std::time::Duration::from_secs(14 * 86400),
	)
	.await
	.unwrap();
	let peer = Peer::fresh(&db).await;
	let (candidate, import) = transfer(&db, &peer).await;
	merge::prepare(&peer.pool, peer.context, &db.keyring, &candidate, import)
		.await
		.expect("a deferred foreign key must become a per-record pending dependency before COMMIT");
	let c = candidate.pool(&peer.pool).get().await.unwrap();
	let row = c
		.query_one(
			"SELECT state,reason FROM hydra.snapshot_projection_record WHERE generation=$1 AND event_id=$2",
			&[&candidate.generation, &action],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, String>(0), "pending");
	assert_eq!(row.get::<_, String>(1), "PENDING_DEPENDENCY");
	assert_eq!(c.query_one("SELECT count(*) FROM replica_state", &[]).await.unwrap().get::<_, i64>(0), 0);
	assert_eq!(
		c.query_one("SELECT count(*) FROM applied_projection_fact WHERE kind='replica_update'", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"failed facts must not advance the monotone revision"
	);
}

#[tokio::test]
async fn p13_incomplete_binding_projection_waits_for_its_primary_instead_of_aborting_snapshot_merge() {
	use prost::Message;
	use serde_json::json;
	let (db, _, bucket, profile, _) = super::cache::setup().await;
	let source = Uuid::new_v4();
	let binding = Uuid::new_v4();
	db.pool.get().await.unwrap().execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id) VALUES($1,'https://localhost:1','https://localhost:1','secondary','r1','path',$2)", &[&source,&profile]).await.unwrap();
	let action = Uuid::new_v4();
	let epoch = Uuid::new_v4();
	let clock = p::clock::next(db.secondary, action, None).unwrap();
	let fields = [
		("bucket_id", json!(bucket)),
		("source_id", json!(source)),
		("observe_external", json!(false)),
		("read_priority", json!(1)),
		("desired_enabled", json!(true)),
		("admitted_capability_revision", json!(null)),
		("public_revision", json!(Uuid::new_v4())),
		("mode_epoch", json!("0")),
		("scan_interval_seconds", json!("86400")),
	];
	let mut events = Vec::new();
	for (index, (field, value)) in fields.iter().enumerate() {
		let payload = p::EventPayload {
			record: Some(p::event_payload::Record::ConfigMutation(p::ConfigMutation {
				action_id: action.as_bytes().to_vec(),
				entity_type: "bindings".into(),
				entity_id: binding.as_bytes().to_vec(),
				field_path: (*field).into(),
				clock: Some(clock.clone()),
				value: Some(p::config_mutation::Value::ValidatedJson(serde_json::to_vec(value).unwrap())),
				action_group_index: index as u32,
				action_group_count: fields.len() as u32,
				entity_generation: 1,
				..Default::default()
			})),
		};
		let mut event = p::JournalEvent {
			installation_id: db.context.installation.as_bytes().to_vec(),
			producer_site_id: db.secondary.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			sequence: index as u64 + 1,
			event_id: Uuid::new_v4().as_bytes().to_vec(),
			schema_version: 3,
			min_reader_version: 3,
			payload_bytes: payload.encode_to_vec(),
			..Default::default()
		};
		event.envelope_sha256 = p::wire::envelope_hash(&event).unwrap();
		events.push(event.encode_to_vec());
	}
	p::receive::accept(
		&db.pool,
		db.context,
		db.secondary,
		&p::EventBatch { events },
		std::time::Duration::from_secs(14 * 86400),
	)
	.await
	.unwrap();
	let manifest = snapshot::export(
		&db.pool,
		&snapshot::ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: db.secondary,
			worker: Uuid::new_v4(),
			limits: Default::default(),
		},
	)
	.await
	.unwrap();
	let operation = Uuid::new_v4();
	let import = Import::begin(
		&db.pool,
		&ImportRequest {
			context: p::journal::Context {
				site: db.secondary,
				..db.context
			},
			donor: db.context.site,
			operation,
			worker: Uuid::new_v4(),
			limits: Default::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	for n in 0..manifest.total_chunks {
		import
			.accept(
				&db.pool,
				&snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), n)
					.await
					.unwrap()
					.unwrap(),
			)
			.await
			.unwrap();
	}
	import.finish(&db.pool, &db.keyring).await.unwrap();
	let candidate = Candidate::begin(&db.pool, 1, operation, Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&db.pool).await.unwrap();
	// Only the inactive candidate lacks its primary projection. The active
	// installation stays valid, as it does throughout a fresh receiver import.
	candidate
		.pool(&db.pool)
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE bucket_source SET desired_enabled=false,read_priority=NULL WHERE bucket_id=$1",
			&[&bucket],
		)
		.await
		.unwrap();
	merge::prepare(&db.pool, db.context, &db.keyring, &candidate, import.id)
		.await
		.expect("a missing primary projection is a pending dependency during snapshot replay");
	let c = candidate.pool(&db.pool).get().await.unwrap();
	assert_eq!(
		c.query_one(
			"SELECT count(*) FROM hydra.snapshot_projection_record WHERE generation=$1 AND action_group=$2 AND state='pending' AND reason='PENDING_BINDING_PRIMARY'",
			&[&candidate.generation, &action]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		fields.len() as i64
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM bucket_source WHERE desired_enabled", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"an invalid intermediate binding cannot become effective"
	);
}

#[tokio::test]
async fn p13_cipher_rotation_requires_only_the_selected_key_and_authenticates_its_tag() {
	let db = Database::fresh(true).await;
	let user = Uuid::new_v4();
	let new_key = Uuid::new_v4();
	let ring = KeyRing::parse(&SecretString::from(
		serde_json::json!({"version":1,"activeKeyId":new_key,"keys":{new_key.to_string():"AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwM="}}).to_string(),
	))
	.unwrap();
	let mut expected = String::new();
	for (index, keys) in [&db.keyring, &ring].into_iter().enumerate() {
		let phc = s3_hydra::password::Passwords
			.hash(SecretString::from(format!("P13-rotated-password-canary-{index}-long")))
			.await
			.unwrap();
		expected = phc.expose_secret().to_owned();
		let mut c = db.pool.get().await.unwrap();
		let tx = c.transaction().await.unwrap();
		tx.execute(
			"INSERT INTO ui_user(id,normalized_login,role,state) VALUES($1,'rotated-admin','full_access','active') ON CONFLICT DO NOTHING",
			&[&user],
		)
		.await
		.unwrap();
		tx.execute(
			"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2) ON CONFLICT(user_id) DO UPDATE SET password_hash=excluded.password_hash",
			&[&user, &phc.expose_secret()],
		)
		.await
		.unwrap();
		p::config::capture(&tx, keys, "users", user, Uuid::new_v4()).await.unwrap();
		tx.commit().await.unwrap();
	}
	let peer = Peer::fresh(&db).await;
	let manifest = snapshot::export(
		&db.pool,
		&snapshot::ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: peer.context.site,
			worker: Uuid::new_v4(),
			limits: Default::default(),
		},
	)
	.await
	.unwrap();
	assert_eq!(
		manifest.required_key_ids,
		vec![new_key.to_string()],
		"superseded ciphertext remains history, not a dependency on a retired KEK"
	);
	let import = Import::begin(
		&peer.pool,
		&ImportRequest {
			context: peer.context,
			donor: db.context.site,
			operation: Uuid::new_v4(),
			worker: Uuid::new_v4(),
			limits: Default::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	for n in 0..manifest.total_chunks {
		let c = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), n)
			.await
			.unwrap()
			.unwrap();
		import.accept(&peer.pool, &c).await.unwrap();
	}
	let wrong = KeyRing::parse(&SecretString::from(
		serde_json::json!({"version":1,"activeKeyId":new_key,"keys":{new_key.to_string():"BAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQ="}}).to_string(),
	))
	.unwrap();
	assert!(
		import.finish(&peer.pool, &wrong).await.is_err(),
		"the selected ciphertext must still authenticate with its actual key"
	);
	import
		.finish(&peer.pool, &ring)
		.await
		.expect("old missing KEK must not block a superseded field");
	let candidate = Candidate::begin(&peer.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&peer.pool).await.unwrap();
	merge::prepare(&peer.pool, peer.context, &ring, &candidate, import.id).await.unwrap();
	overlay::activate(&peer.pool, peer.context, &ring, &candidate).await.unwrap();
	let hash: String = peer
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT password_hash FROM local_credential WHERE user_id=$1", &[&user])
		.await
		.unwrap()
		.get(0);
	assert_eq!(SecretString::from(hash).expose_secret(), &expected);
}

#[tokio::test]
async fn p13_nullable_key_registers_survive_local_clone_and_snapshot_replay_without_stopping_workers() {
	let (db, _, _, profile, _) = super::cache::setup().await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	p::config::capture(&tx, &db.keyring, "credentials", profile, Uuid::new_v4()).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	while !p::journal::publish(&db.pool, 100).await.unwrap().is_empty() {}
	let peer = Peer::fresh(&db).await;
	let epoch: Uuid = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT epoch FROM publication_state", &[])
		.await
		.unwrap()
		.get(0);
	let batch = p::journal::pull(&db.pool, epoch, 0, 100, p::wire::MAX_MESSAGE - 16).await.unwrap();
	let Some(p::journal_result::Result::Batch(batch)) = batch.result else {
		panic!("configuration source missing")
	};
	p::receive::accept(&peer.pool, peer.context, db.context.site, &batch, std::time::Duration::from_secs(14 * 86400))
		.await
		.unwrap();
	assert!(p::apply::pending_batch(&peer.pool, peer.context, &db.keyring).await.unwrap() > 0);
	let (candidate, import) = transfer(&db, &peer).await;
	merge::prepare(&peer.pool, peer.context, &db.keyring, &candidate, import)
		.await
		.expect("nullable configuration values must not panic or terminate the recovery worker");
	overlay::activate(&peer.pool, peer.context, &db.keyring, &candidate).await.unwrap();
	let c = peer.pool.get().await.unwrap();
	assert!(
		c.query_one("SELECT count(*)>0 FROM config_register WHERE field_path IN ('expires_at','revoked_at')", &[])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
}
