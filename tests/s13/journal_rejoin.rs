use super::support::Database;
use s3_hydra::{
	recovery::peer_control,
	replication::{self as p, journal},
};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

#[tokio::test]
async fn p13_journal_offer_proves_the_retained_epoch_without_creating_a_snapshot() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	for _ in 0..3 {
		let id = Uuid::new_v4();
		let (payload, clock) = db.payload(id);
		journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
			.await
			.unwrap();
	}
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	drop(c);
	let req = p::RecoveryControlRequest {
		installation_id: db.context.installation.as_bytes().to_vec(),
		sender_site_id: db.secondary.as_bytes().to_vec(),
		recovery_operation_id: Uuid::new_v4().as_bytes().to_vec(),
		decision_generation: 1,
		request_journal: true,
		recipient_generation: 1,
		known_journal_epoch: epoch.as_bytes().to_vec(),
		recipient_journal_epoch: Uuid::new_v4().as_bytes().to_vec(),
		..Default::default()
	};
	let reply = peer_control::offer(&db.pool, db.context, db.secondary, &req)
		.await
		.expect("a continuous retained journal needs its own durable grant, without a full metadata export");
	assert_eq!(reply.phase, "complete");
	assert_eq!(reply.grant_id.len(), 16);
	assert!(reply.snapshot_id.is_empty());
	assert_eq!(reply.journal_epoch, epoch.as_bytes());
	assert_eq!(reply.published_through, 3);
	assert_eq!(reply.oldest_retained_sequence, 1);
	assert_eq!(
		peer_control::offer(&db.pool, db.context, db.secondary, &req).await.unwrap().grant_id,
		reply.grant_id
	);
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.snapshot_manifest", &[]).await.unwrap().get::<_, i64>(0),
		0
	);
	drop(c);
	let mut wrong = req.clone();
	wrong.recovery_operation_id = Uuid::new_v4().as_bytes().to_vec();
	wrong.decision_generation = 2;
	wrong.known_journal_epoch = Uuid::new_v4().as_bytes().to_vec();
	assert!(peer_control::offer(&db.pool, db.context, db.secondary, &wrong).await.is_err());
	db.pool
		.get()
		.await
		.unwrap()
		.execute("DELETE FROM published_event WHERE epoch=$1 AND sequence=2", &[&epoch])
		.await
		.unwrap();
	let mut gap = req.clone();
	gap.recovery_operation_id = Uuid::new_v4().as_bytes().to_vec();
	gap.decision_generation = 2;
	assert!(
		peer_control::offer(&db.pool, db.context, db.secondary, &gap).await.is_err(),
		"an interior gap is not a valid retained prefix"
	);
}

async fn bucket(pool: &s3_hydra::state::database::Pool, keys: &s3_hydra::security::KeyRing, name: &str) -> Uuid {
	let id = Uuid::new_v4();
	let mut c = pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,$2)", &[&id, &name])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'time_order','off')",
		&[&id],
	)
	.await
	.unwrap();
	p::config::capture(&tx, keys, "buckets", id, Uuid::new_v4()).await.unwrap();
	p::config::capture(&tx, keys, "policies", id, Uuid::new_v4()).await.unwrap();
	tx.commit().await.unwrap();
	id
}

#[tokio::test]
async fn p13_journal_rejoin_exchanges_both_histories_and_completes_without_a_projection_switch() {
	journal_runtime(false, false).await;
}

#[tokio::test]
async fn p13_journal_refusal_terminates_the_decision_without_falling_back_to_snapshot() {
	journal_runtime(true, false).await;
}

#[tokio::test]
async fn p13_long_journal_rejoin_renews_original_scoped_access_without_a_snapshot() {
	journal_runtime(false, true).await;
}

async fn journal_runtime(refuse_next: bool, expire: bool) {
	use s3_hydra::{
		management::Management,
		recovery::{
			operations::{self, Enqueue},
			worker::Worker,
		},
		replication::service::Service,
	};
	let db = Database::fresh(true).await;
	let peer = super::pair::Peer::fresh(&db).await;
	let remote_bucket = bucket(&db.pool, &db.keyring, "journal-remote").await;
	let local_bucket = bucket(&peer.pool, &db.keyring, "journal-local").await;
	journal::publish(&db.pool, 100).await.unwrap();
	let epoch: Uuid = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT epoch FROM publication_state", &[])
		.await
		.unwrap()
		.get(0);
	peer.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE peer_state SET remote_epoch=$2,mode='manual_rejoin_required',gate_reason='ABSENCE_THRESHOLD' WHERE remote_site_id=$1",
			&[&db.context.site, &epoch],
		)
		.await
		.unwrap();
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='ABSENCE_THRESHOLD' WHERE remote_site_id=$1",
			&[&peer.context.site],
		)
		.await
		.unwrap();
	let server = super::peer_server::Server::start(&db).await;
	let mut config = peer.config.config.replication.peer.clone();
	config.sites.iter_mut().find(|s| s.id == db.context.site).unwrap().endpoint = server.target.endpoint.clone();
	let recovery = s3_hydra::state::recovery::Guard::new(peer.context.installation, peer.context.site, 0);
	recovery.observe(true).unwrap();
	let service = Service {
		context: peer.context,
		config,
		pool: peer.pool.clone(),
		absence: Duration::from_secs(14 * 86400),
		recovery,
		keyring: db.keyring.clone(),
	};
	let id = Uuid::new_v4();
	let worker = Worker {
		management: Management::new(&peer.config, peer.pool.clone()).await.unwrap(),
		objects: None,
		peer: Some(service),
		memory: Arc::new(tokio::sync::Semaphore::new(32 * 1024 * 1024)),
		instance: Uuid::new_v4(),
	};
	operations::enqueue(
		&peer.pool,
		&Enqueue {
			id,
			local: peer.context.site,
			remote: Some(db.context.site),
			kind: "rejoin_journal".into(),
			expected_generation: 1,
			decision_generation: 1,
			body: serde_json::json!({"reason":"owned journal-only empty-source rejoin"}),
		},
	)
	.await
	.unwrap();
	let mut expired = false;
	tokio::time::timeout(Duration::from_secs(25), async {
		loop {
			worker
				.pending()
				.await
				.expect("journal rejoin must replay both durable histories without constructing a snapshot");
			let phase: String = peer
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&id])
				.await
				.unwrap()
				.get(0);
			if phase == "complete" {
				break;
			}
			if expire && !expired && phase == "reconcile" {
				db.pool
					.get()
					.await
					.unwrap()
					.execute(
						"UPDATE hydra.journal_recovery_grant SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id=$1",
						&[&id],
					)
					.await
					.unwrap();
				peer.pool
					.get()
					.await
					.unwrap()
					.execute(
						"UPDATE hydra.recovery_operation SET progress=jsonb_set(progress,'{grantRenewedAt}','\"0\"') WHERE id=$1",
						&[&id],
					)
					.await
					.unwrap();
				expired = true;
			}
			tokio::task::yield_now().await;
		}
	})
	.await
	.unwrap();
	for (pool, expected, remote) in [(&peer.pool, remote_bucket, db.context.site), (&db.pool, local_bucket, peer.context.site)] {
		let c = pool.get().await.unwrap();
		assert_eq!(c.projection_generation(), Some(1));
		assert!(
			c.query_one("SELECT EXISTS(SELECT 1 FROM virtual_bucket WHERE id=$1)", &[&expected])
				.await
				.unwrap()
				.get::<_, bool>(0)
		);
		assert_eq!(
			c.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&remote])
				.await
				.unwrap()
				.get::<_, String>(0),
			"connected"
		);
		assert_eq!(
			c.query_one("SELECT count(*) FROM hydra.snapshot_manifest", &[]).await.unwrap().get::<_, i64>(0),
			0
		);
	}
	if refuse_next {
		let lost = bucket(&db.pool, &db.keyring, "lost-journal-tail").await;
		journal::publish(&db.pool, 100).await.unwrap();
		db.pool
			.get()
			.await
			.unwrap()
			.execute("DELETE FROM published_event WHERE sequence=(SELECT max(sequence) FROM published_event)", &[])
			.await
			.unwrap();
		for (pool, remote) in [(&db.pool, peer.context.site), (&peer.pool, db.context.site)] {
			pool.get()
				.await
				.unwrap()
				.execute(
					"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='ABSENCE_THRESHOLD' WHERE remote_site_id=$1",
					&[&remote],
				)
				.await
				.unwrap();
		}
		let failed = Uuid::new_v4();
		operations::enqueue(
			&peer.pool,
			&Enqueue {
				id: failed,
				local: peer.context.site,
				remote: Some(db.context.site),
				kind: "rejoin_journal".into(),
				expected_generation: 1,
				decision_generation: 2,
				body: serde_json::json!({"reason":"owned retained-gap fault"}),
			},
		)
		.await
		.unwrap();
		assert!(matches!(
			worker.pending().await,
			Err(s3_hydra::state::StateError::Peer("RECOVERY_JOURNAL_UNAVAILABLE"))
		));
		let c = peer.pool.get().await.unwrap();
		assert_eq!(
			c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&failed])
				.await
				.unwrap()
				.get::<_, String>(0),
			"failed",
			"a confirmed journal refusal must release the decision slot, without an endless hidden retry"
		);
		assert!(
			!c.query_one("SELECT EXISTS(SELECT 1 FROM virtual_bucket WHERE id=$1)", &[&lost])
				.await
				.unwrap()
				.get::<_, bool>(0)
		);
		assert_eq!(
			c.query_one("SELECT count(*) FROM hydra.snapshot_manifest", &[]).await.unwrap().get::<_, i64>(0),
			0
		);
		assert_eq!(c.projection_generation(), Some(1));
		drop(c);
		operations::enqueue(
			&peer.pool,
			&Enqueue {
				id: Uuid::new_v4(),
				local: peer.context.site,
				remote: Some(db.context.site),
				kind: "rejoin_snapshot".into(),
				expected_generation: 1,
				decision_generation: 3,
				body: serde_json::json!({"reason":"explicit alternative after journal refusal"}),
			},
		)
		.await
		.unwrap();
	}
	server.close().await;
}
