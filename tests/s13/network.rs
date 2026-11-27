use s3_hydra::{
	recovery::snapshot::{
		self, Limits,
		import::{Import, ImportRequest},
	},
	replication::{self as p, connector, identity, service::Service},
	runtime::config::{Config, PeerSite},
	state,
};
use std::time::Duration;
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
async fn p13_mtls_snapshot_stream_requires_grant_and_survives_a_client_restart() {
	snapshot_rejoin(false, false, false).await;
}

#[tokio::test]
async fn p13_new_integrity_gate_blocks_candidate_receive_and_cutover() {
	snapshot_rejoin(true, false, false).await;
}

#[tokio::test]
async fn p13_long_rejoin_renews_an_expired_snapshot_grant_before_final_catchup() {
	snapshot_rejoin(false, true, false).await;
}

#[tokio::test]
async fn p13_checkpoint_input_change_returns_to_reconcile_instead_of_deferring_forever() {
	snapshot_rejoin(false, false, true).await;
}

async fn snapshot_rejoin(invalidate_decision: bool, expire_grant: bool, changed_inputs: bool) {
	let (db, manifest, req) = super::transfer::fixture().await;
	let peer = super::pair::Peer::fresh(&db).await;
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='ABSENCE_THRESHOLD' WHERE remote_site_id=$1",
			&[&db.secondary],
		)
		.await
		.unwrap();
	let path = std::path::PathBuf::from(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap());
	let dir = path.parent().unwrap();
	let config = Config::parse(&std::fs::read_to_string(&path).unwrap()).unwrap();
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
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let remote = PeerSite {
		id: db.context.site,
		name: "snapshot-donor".into(),
		endpoint: format!("https://localhost:{}", listener.local_addr().unwrap().port()),
	};
	let gate = identity::Gate::new(db.context, &service.config);
	let (stop, rx) = tokio::sync::watch::channel(false);
	let server = tokio::spawn(p::service::serve(listener, service.clone(), gate.clone(), rx));
	let _stop = Stop(server.abort_handle());
	let secondary = Config::parse(&std::fs::read_to_string(dir.join("hydra-2.json")).unwrap()).unwrap();
	let client_service = Service {
		context: peer.context,
		config: secondary.replication.peer,
		..service.clone()
	};
	let mut client = connector::connect(&client_service, &remote).await.unwrap();
	p::journal::publish(&db.pool, 100).await.unwrap();
	let recipient_epoch: Uuid = peer
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT epoch FROM publication_state", &[])
		.await
		.unwrap()
		.get(0);
	let offer = p::RecoveryControlRequest {
		installation_id: db.context.installation.as_bytes().to_vec(),
		sender_site_id: db.secondary.as_bytes().to_vec(),
		recovery_operation_id: Uuid::new_v4().as_bytes().to_vec(),
		decision_generation: 1,
		request_snapshot: true,
		recipient_journal_epoch: recipient_epoch.as_bytes().to_vec(),
		..Default::default()
	};
	let queued = client.recovery_control(request(db.secondary, offer.clone())).await.unwrap().into_inner();
	assert_eq!(queued.phase, "queued");
	let worker = s3_hydra::recovery::worker::Worker {
		management: s3_hydra::management::Management::new(
			&Config::parse(&std::fs::read_to_string(&path).unwrap())
				.unwrap()
				.validate(s3_hydra::runtime::config::CommandKind::Serve)
				.unwrap(),
			db.pool.clone(),
		)
		.await
		.unwrap(),
		objects: None,
		peer: Some(service.clone()),
		memory: gate.memory.clone(),
		instance: Uuid::new_v4(),
	};
	assert!(worker.pending().await.unwrap());
	let ready = client.recovery_control(request(db.secondary, offer.clone())).await.unwrap().into_inner();
	assert_eq!(ready.phase, "complete");
	assert_eq!(ready.grant_id.len(), 16);
	assert_eq!(ready.snapshot_id.len(), 16);
	let mut wrong_epoch = offer.clone();
	wrong_epoch.recipient_journal_epoch = Uuid::new_v4().as_bytes().to_vec();
	assert!(
		client.recovery_control(request(db.secondary, wrong_epoch)).await.is_err(),
		"an operation cannot be reused for a different recipient journal"
	);
	let operation = Uuid::from_slice(&offer.recovery_operation_id).unwrap();
	let management = s3_hydra::management::Management::new(&peer.config, peer.pool.clone()).await.unwrap();
	peer.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='ABSENCE_THRESHOLD' WHERE remote_site_id=$1",
			&[&db.context.site],
		)
		.await
		.unwrap();
	let mut receiver_service = client_service.clone();
	receiver_service.pool = peer.pool.clone();
	receiver_service.config.sites.iter_mut().find(|v| v.id == remote.id).unwrap().endpoint = remote.endpoint.clone();
	s3_hydra::recovery::operations::enqueue(
		&peer.pool,
		&s3_hydra::recovery::operations::Enqueue {
			id: operation,
			local: peer.context.site,
			remote: Some(remote.id),
			kind: "rejoin_snapshot".into(),
			expected_generation: 1,
			decision_generation: 1,
			body: serde_json::json!({"reason":"local worker transfer"}),
		},
	)
	.await
	.unwrap();
	let receiver = std::sync::Arc::new(s3_hydra::recovery::worker::Worker {
		management,
		objects: None,
		peer: Some(receiver_service),
		memory: std::sync::Arc::new(tokio::sync::Semaphore::new(32 * 1024 * 1024)),
		instance: Uuid::new_v4(),
	});
	for _ in 0..20 {
		assert!(receiver.pending().await.expect("receiver must fetch and verify the offered snapshot"));
		let phase: String = peer
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get(0);
		if phase == "overlay" {
			break;
		}
	}
	let c = peer.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get::<_, String>(0),
		"overlay"
	);
	assert_eq!(c.query_one("SELECT count(*) FROM hydra.snapshot_manifest m JOIN hydra.snapshot_import_state s USING(id) WHERE recovery_operation_id=$1 AND lifecycle='complete' AND verified_at IS NOT NULL", &[&operation]).await.unwrap().get::<_,i64>(0),1);
	assert_eq!(
		c.query_one("SELECT active_generation FROM hydra.projection_state WHERE singleton", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1,
		"transfer must not activate an unmerged projection"
	);
	drop(c);
	assert!(receiver.pending().await.expect("verified import must prepare a semantic candidate"));
	let c = peer.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get::<_, String>(0),
		"catchup"
	);
	assert_eq!(
		c.query_one("SELECT active_generation FROM hydra.projection_state WHERE singleton", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1,
		"a candidate is not active before journal catchup"
	);
	assert_eq!(
		c.query_one(
			"SELECT count(*) FROM hydra.projection_generation WHERE recovery_operation_id=$1 AND state='building'",
			&[&operation]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		1
	);
	drop(c);
	let snapshot_id = Uuid::from_slice(&manifest.snapshot_id).unwrap();
	let mut c = peer.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let action = Uuid::new_v4();
	let (mut event, _) = db.payload(action);
	let bucket: Uuid = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT id FROM virtual_bucket WHERE client_name='p13-cache'", &[])
		.await
		.unwrap()
		.get(0);
	let clock = p::clock::next(peer.context.site, action, None).unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p13-cache')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'time_order','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	p::config::capture(&tx, &db.keyring, "buckets", bucket, Uuid::new_v4()).await.unwrap();
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut event.record {
		v.first_seen_clock = Some(clock.clone());
		v.bucket_id = bucket.as_bytes().to_vec();
	}
	p::journal::append(&tx, peer.context, action, action, "capability_requirement", &event, &clock, None)
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	p::journal::publish(&peer.pool, 100).await.unwrap();
	let c = peer.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	let raw: Vec<Vec<u8>> = c
		.query("SELECT canonical_bytes FROM published_event ORDER BY sequence", &[])
		.await
		.unwrap()
		.iter()
		.map(|r| r.get(0))
		.collect();
	drop(c);
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='ABSENCE_THRESHOLD',remote_epoch=$2 WHERE remote_site_id=$1",
			&[&db.secondary, &epoch],
		)
		.await
		.unwrap();
	let batch = p::EventBatch { events: raw };
	let ordinary = client.push_batch(request(db.secondary, batch.clone())).await.unwrap().into_inner();
	assert!(matches!(ordinary.result, Some(p::batch_result::Result::Problem(_))));
	let recovery = p::RecoveryControlRequest {
		installation_id: peer.context.installation.as_bytes().to_vec(),
		sender_site_id: peer.context.site.as_bytes().to_vec(),
		recovery_operation_id: operation.as_bytes().to_vec(),
		grant_id: ready.grant_id.clone(),
		snapshot_id: ready.snapshot_id.clone(),
		decision_generation: 1,
		recipient_generation: 2,
		recovery_batch: Some(batch),
		recipient_journal_epoch: recipient_epoch.as_bytes().to_vec(),
		..Default::default()
	};
	let accepted = client
		.recovery_control(request(db.secondary, recovery.clone()))
		.await
		.expect("operator-scoped delivery must work while ordinary peer merge remains gated")
		.into_inner();
	assert!(matches!(accepted.batch_result.and_then(|v| v.result), Some(p::batch_result::Result::Ack(_))));
	let mut wrong = recovery.clone();
	wrong.grant_id = Uuid::new_v4().as_bytes().to_vec();
	assert!(client.recovery_control(request(db.secondary, wrong)).await.is_err());
	let c = db.pool.get().await.unwrap();
	assert!(
		c.query_one(
			"SELECT EXISTS(SELECT 1 FROM required_capability WHERE bucket_id=$1 AND feature='range' AND operation='GetObject')",
			&[&bucket]
		)
		.await
		.unwrap()
		.get::<_, bool>(0),
		"authorized recovery must apply ready records without releasing the gate"
	);
	assert_eq!(
		c.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&db.secondary])
			.await
			.unwrap()
			.get::<_, String>(0),
		"manual_rejoin_required",
		"recovery delivery cannot clear the gate"
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM inbox_event WHERE event_id=$1", &[&action])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	drop(c);
	let late = Uuid::new_v4();
	let replacement_attempt = Uuid::new_v4();
	let mut invalid_recipient = offer.clone();
	invalid_recipient.recovery_operation_id = replacement_attempt.as_bytes().to_vec();
	invalid_recipient.recipient_journal_epoch = Uuid::new_v4().as_bytes().to_vec();
	assert!(
		client.recovery_control(request(db.secondary, invalid_recipient)).await.is_err(),
		"a new decision cannot disguise a replaced PG as intact rejoin"
	);
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM hydra.recovery_operation WHERE id=$1", &[&replacement_attempt])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
	let local_late = Uuid::new_v4();
	let (mut local_payload, _) = db.payload(local_late);
	let local_clock = p::clock::next(peer.context.site, local_late, None).unwrap();
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut local_payload.record {
		v.bucket_id = bucket.as_bytes().to_vec();
		v.first_seen_clock = Some(local_clock.clone());
		v.required_evidence = vec!["functional_negative".into()];
	}
	let mut c = peer.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,'range','GetObject',ARRAY['functional_negative'],'first_use',0)", &[&bucket]).await.unwrap();
	p::journal::append(
		&tx,
		peer.context,
		local_late,
		local_late,
		"capability_requirement",
		&local_payload,
		&local_clock,
		None,
	)
	.await
	.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let (mut payload, clock) = db.payload(late);
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut payload.record {
		v.bucket_id = bucket.as_bytes().to_vec();
		v.operation = "HeadObject".into();
	}
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,'range','HeadObject',ARRAY['functional_positive'],'first_use',0)", &[&bucket]).await.unwrap();
	p::journal::append(&tx, db.context, late, late, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	p::journal::publish(&db.pool, 100).await.unwrap();
	if invalidate_decision {
		let mut blocker = db.owner.get().await.unwrap();
		let relation: u32 = blocker.query_one("SELECT 'published_event'::regclass::oid", &[]).await.unwrap().get(0);
		let tx = blocker.transaction().await.unwrap();
		tx.batch_execute("LOCK TABLE published_event IN ACCESS EXCLUSIVE MODE").await.unwrap();
		let pending = receiver.clone();
		let task = tokio::spawn(async move { pending.pending().await });
		let inspector = db.owner.get().await.unwrap();
		tokio::time::timeout(Duration::from_secs(3), async {
			loop {
				let waiting: bool = inspector
					.query_one("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE relation=$1 AND NOT granted)", &[&relation])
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
		.expect("donor Hello must reach the relation-lock barrier after the local decision precheck");
		peer.pool
			.get()
			.await
			.unwrap()
			.execute("UPDATE peer_state SET gate_reason='HASH_CONFLICT' WHERE remote_site_id=$1", &[&db.context.site])
			.await
			.unwrap();
		tx.commit().await.unwrap();
		drop(inspector);
		drop(blocker);
		let result = tokio::time::timeout(Duration::from_secs(10), task).await.unwrap().unwrap();
		assert!(
			matches!(result, Err(state::StateError::Peer("RECOVERY_DECISION_STALE"))),
			"candidate path must validate the active gate after the barrier: {result:?}"
		);
		let c = peer.pool.get().await.unwrap();
		assert_eq!(
			c.query_one("SELECT active_generation FROM hydra.projection_state WHERE singleton", &[])
				.await
				.unwrap()
				.get::<_, i64>(0),
			1
		);
		assert_eq!(
			c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
				.await
				.unwrap()
				.get::<_, String>(0),
			"failed"
		);
		assert_eq!(
			c.query_one("SELECT gate_reason FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
				.await
				.unwrap()
				.get::<_, String>(0),
			"HASH_CONFLICT"
		);
		stop.send(true).unwrap();
		tokio::time::timeout(Duration::from_secs(5), server).await.unwrap().unwrap().unwrap();
		assert_eq!(gate.memory.available_permits(), 32 * 1024 * 1024);
		return;
	}
	for _ in 0..20 {
		assert!(
			receiver
				.pending()
				.await
				.expect("authorized rejoin must exchange the journal tail in both directions")
		);
		let phase: String = peer
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get(0);
		if phase == "switch" {
			break;
		}
	}
	let c = peer.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get::<_, String>(0),
		"switch"
	);
	assert_eq!(c.projection_generation(), Some(1));
	drop(c);
	assert!(receiver.pending().await.expect("prepared generation must switch once"));
	let c = peer.pool.get().await.unwrap();
	assert_eq!(c.projection_generation(), Some(2));
	assert!(
		c.query_one(
			"SELECT EXISTS(SELECT 1 FROM required_capability WHERE bucket_id=$1 AND feature='range' AND operation='HeadObject')",
			&[&bucket]
		)
		.await
		.unwrap()
		.get::<_, bool>(0),
		"a post-snapshot source event must be applied before cutover"
	);
	assert_eq!(
		c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get::<_, String>(0),
		"reconcile"
	);
	assert_eq!(
		c.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
			.await
			.unwrap()
			.get::<_, String>(0),
		"manual_rejoin_required"
	);
	drop(c);
	assert!(db.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM required_capability WHERE bucket_id=$1 AND feature='range' AND operation='GetObject' AND required_evidence @> ARRAY['functional_negative'])", &[&bucket]).await.unwrap().get::<_,bool>(0),"the rejoin worker must also deliver local post-snapshot history to the donor");
	peer.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE hydra.recovery_operation SET phase='switch' WHERE id=$1", &[&operation])
		.await
		.unwrap();
	assert!(receiver.pending().await.expect("lost switch job receipt must resolve the existing generation"));
	let c = peer.pool.get().await.unwrap();
	assert_eq!(c.projection_generation(), Some(2));
	assert_eq!(
		c.query_one("SELECT max(generation) FROM hydra.projection_generation", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		2
	);
	assert_eq!(
		c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get::<_, String>(0),
		"reconcile"
	);
	drop(c);
	// This metadata-only fixture has synthetic, non-serving sources. With no
	// enabled bindings the native walk is genuinely empty; native ON/OFF walks
	// are exercised separately against owned MinIO, not claimed by this case.
	peer.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE bucket_source SET desired_enabled=false", &[])
		.await
		.unwrap();
	assert!(receiver.pending().await.expect("an empty participating-source set completes reconciliation"));
	if expire_grant {
		db.pool
			.get()
			.await
			.unwrap()
			.execute(
				"UPDATE hydra.snapshot_grant SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id=$1",
				&[&operation],
			)
			.await
			.unwrap();
		peer.pool
			.get()
			.await
			.unwrap()
			.execute(
				"UPDATE hydra.recovery_operation SET progress=jsonb_set(progress,'{grantRenewedAt}','\"0\"') WHERE id=$1",
				&[&operation],
			)
			.await
			.unwrap();
	}
	let final_action = Uuid::new_v4();
	let (mut final_payload, final_clock) = db.payload(final_action);
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut final_payload.record {
		v.bucket_id = bucket.as_bytes().to_vec();
		v.capability = "post_reconcile".into();
	}
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,'post_reconcile','GetObject',ARRAY['functional_positive'],'first_use',0)", &[&bucket]).await.unwrap();
	p::journal::append(
		&tx,
		db.context,
		final_action,
		final_action,
		"capability_requirement",
		&final_payload,
		&final_clock,
		None,
	)
	.await
	.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	p::journal::publish(&db.pool, 100).await.unwrap();
	for _ in 0..20 {
		receiver
			.pending()
			.await
			.expect("final catchup must use the active generation instead of allocating another candidate");
		let phase: String = peer
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get(0);
		if phase == "checkpoint" {
			break;
		}
	}
	let c = peer.pool.get().await.unwrap();
	assert_eq!(c.projection_generation(), Some(2));
	assert_eq!(
		c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get::<_, String>(0),
		"checkpoint"
	);
	assert!(
		c.query_one(
			"SELECT EXISTS(SELECT 1 FROM required_capability WHERE bucket_id=$1 AND feature='post_reconcile')",
			&[&bucket]
		)
		.await
		.unwrap()
		.get::<_, bool>(0),
		"the final pass includes facts committed after the S3 walk"
	);
	assert_eq!(
		c.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
			.await
			.unwrap()
			.get::<_, String>(0),
		"manual_rejoin_required"
	);
	drop(c);
	if changed_inputs {
		let c = peer.pool.get().await.unwrap();
		let source = Uuid::new_v4();
		let binding = Uuid::new_v4();
		c.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id) SELECT $1,'https://localhost:1','https://localhost:1','post-proof-fixture','r1','path',profile_id FROM backend_credential LIMIT 1", &[&source]).await.unwrap();
		c.execute(
			"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state,read_priority) VALUES($1,$2,$3,'active',0)",
			&[&binding, &bucket, &source],
		)
		.await
		.unwrap();
		c.execute("INSERT INTO hydra.recovery_binding_scan(operation_id,binding_id,bucket_id,source_id,generation,config_generation,credential_generation,mode_epoch,child_operation,state) SELECT $1,b.id,b.bucket_id,b.source_id,2,s.config_generation,k.generation,b.mode_epoch,gen_random_uuid(),'complete' FROM bucket_source b JOIN source_connection s ON s.id=b.source_id JOIN backend_credential k ON k.profile_id=s.credential_id WHERE b.id=$2", &[&operation,&binding]).await.unwrap();
		c.execute("UPDATE bucket_source SET mode_epoch=mode_epoch+1 WHERE id=$1", &[&binding])
			.await
			.unwrap();
		drop(c);
		let _ = receiver.pending().await;
		let c = peer.pool.get().await.unwrap();
		assert_eq!(
			c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
				.await
				.unwrap()
				.get::<_, String>(0),
			"reconcile",
			"a changed completed proof must return to the only phase that refreshes its inputs"
		);
		// This fixture has synthetic non-serving sources. Native refresh is proved
		// separately by reconcile::p13_rejoin_input_generation_change... .
		c.execute("UPDATE bucket_source SET desired_enabled=false WHERE id=$1", &[&binding])
			.await
			.unwrap();
		c.execute("DELETE FROM hydra.recovery_binding_scan WHERE operation_id=$1", &[&operation])
			.await
			.unwrap();
		drop(c);
		for _ in 0..30 {
			receiver.pending().await.unwrap();
			if peer
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
				.await
				.unwrap()
				.get::<_, String>(0)
				== "checkpoint"
			{
				break;
			}
		}
	}
	assert!(receiver.pending().await.expect("completion requires the durable remote checkpoint ACK"));
	let c = peer.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get::<_, String>(0),
		"complete"
	);
	assert_eq!(
		c.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
			.await
			.unwrap()
			.get::<_, String>(0),
		"connected"
	);
	drop(c);
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&db.secondary])
			.await
			.unwrap()
			.get::<_, String>(0),
		"connected",
		"only explicit completed recovery, not Hello/Heartbeat, opens the donor's gate"
	);
	super::normal_connector::after_checkpoint(&db, &peer, &service, receiver.peer.as_ref().unwrap(), bucket).await;
	// A new integrity problem invalidates even an older durable checkpoint.
	peer.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='HASH_CONFLICT' WHERE remote_site_id=$1",
			&[&db.context.site],
		)
		.await
		.unwrap();
	peer.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE hydra.recovery_operation SET phase='checkpoint' WHERE id=$1", &[&operation])
		.await
		.unwrap();
	assert!(receiver.pending().await.is_err(), "a stale decision cannot clear a new integrity gate");
	assert_eq!(
		peer.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&operation])
			.await
			.unwrap()
			.get::<_, String>(0),
		"failed",
		"the stale decision must release admission for a new explicit operator decision"
	);
	assert_eq!(
		peer.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
			.await
			.unwrap()
			.get::<_, String>(0),
		"manual_rejoin_required"
	);
	let grant = snapshot::grant::issue(&db.pool, db.context, snapshot_id, req.operation, db.secondary, 1)
		.await
		.unwrap();
	let query = p::SnapshotRequest {
		recovery_operation_id: req.operation.as_bytes().to_vec(),
		recipient_site_id: db.secondary.as_bytes().to_vec(),
		grant_id: grant.as_bytes().to_vec(),
		snapshot_id: manifest.snapshot_id.clone(),
	};
	let mut invalid = query.clone();
	invalid.grant_id = Uuid::new_v4().as_bytes().to_vec();
	assert!(client.get_snapshot_manifest(request(db.secondary, invalid)).await.is_err());
	assert_eq!(client.get_snapshot_manifest(request(db.secondary, query)).await.unwrap().into_inner(), manifest);
	let imported = Import::begin(
		&peer.pool,
		&ImportRequest {
			context: peer.context,
			donor: db.context.site,
			operation: req.operation,
			worker: req.worker,
			limits: Limits::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	for n in 0..manifest.total_chunks {
		if n == 1 {
			drop(client);
			client = connector::connect(&client_service, &remote).await.unwrap();
		}
		let query = p::SnapshotReadRequest {
			recovery_operation_id: req.operation.as_bytes().to_vec(),
			snapshot_id: manifest.snapshot_id.clone(),
			first_chunk: n,
			max_chunks: 1,
			grant_id: grant.as_bytes().to_vec(),
		};
		let mut stream = client.read_snapshot(request(db.secondary, query)).await.unwrap().into_inner();
		let chunk = stream.message().await.unwrap().unwrap();
		assert_eq!(chunk.chunk_number, n);
		assert!(stream.message().await.unwrap().is_none());
		imported.accept(&peer.pool, &chunk).await.unwrap();
	}
	imported.finish(&peer.pool, &db.keyring).await.unwrap();
	let value = p::RecoveryControlRequest {
		installation_id: db.context.installation.as_bytes().to_vec(),
		sender_site_id: db.secondary.as_bytes().to_vec(),
		recovery_operation_id: req.operation.as_bytes().to_vec(),
		grant_id: grant.as_bytes().to_vec(),
		snapshot_id: manifest.snapshot_id.clone(),
		decision_generation: 1,
		recipient_generation: 2,
		manifest_sha256: manifest.manifest_sha256.clone(),
		s3_reconciled: true,
		complete: true,
		recipient_journal_epoch: recipient_epoch.as_bytes().to_vec(),
		..Default::default()
	};
	let ack = client.recovery_control(request(db.secondary, value.clone())).await.unwrap().into_inner();
	assert!(ack.completed && ack.checkpoint_durable);
	assert!(client.recovery_control(request(db.secondary, value)).await.unwrap().into_inner().completed);
	stop.send(true).unwrap();
	tokio::time::timeout(Duration::from_secs(5), server).await.unwrap().unwrap().unwrap();
	assert_eq!(gate.memory.available_permits(), 32 * 1024 * 1024);
}
