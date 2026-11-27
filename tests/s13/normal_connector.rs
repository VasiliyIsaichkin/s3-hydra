use super::{pair::Peer, support::Database};
use s3_hydra::{
	replication::{self as p, service::Service},
	runtime::config::PeerSite,
	state,
};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

struct Abort(tokio::task::AbortHandle);
impl Drop for Abort {
	fn drop(&mut self) {
		self.0.abort();
	}
}

pub(super) async fn after_checkpoint(db: &Database, peer: &Peer, source: &Service, recipient: &Service, bucket: Uuid) {
	let action = Uuid::new_v4();
	let (mut payload, clock) = db.payload(action);
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut payload.record {
		v.bucket_id = bucket.as_bytes().to_vec();
		v.capability = "post_complete".into();
	}
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,'post_complete','GetObject',ARRAY['functional_positive'],'first_use',0)", &[&bucket]).await.unwrap();
	p::journal::append(&tx, db.context, action, action, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	p::journal::publish(&db.pool, 100).await.unwrap();
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let target = PeerSite {
		id: peer.context.site,
		name: "returned-recipient".into(),
		endpoint: format!("https://localhost:{}", listener.local_addr().unwrap().port()),
	};
	let mut server_service = recipient.clone();
	server_service.recovery = state::recovery::Guard::new(peer.context.installation, peer.context.site, 0);
	server_service.recovery.observe(true).unwrap();
	let server_gate = p::identity::Gate::new(peer.context, &server_service.config);
	let (server_stop, server_rx) = tokio::sync::watch::channel(false);
	let server = tokio::spawn(p::service::serve(listener, server_service, server_gate, server_rx));
	let _server_abort = Abort(server.abort_handle());
	let mut sender = source.clone();
	sender.config.batch_events = 1;
	let sender_gate = p::identity::Gate::new(db.context, &sender.config);
	let wake = Arc::new(tokio::sync::Notify::new());
	let (stop, rx) = tokio::sync::watch::channel(false);
	let connector = tokio::spawn(p::connector::run(sender, target, Uuid::new_v4(), sender_gate, wake.clone(), rx));
	let _connector_abort = Abort(connector.abort_handle());
	let result = tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			let applied = p::apply::pending_batch(&peer.pool, peer.context, &db.keyring).await.unwrap();
			if applied > 0 {
				wake.notify_one();
			}
			let seen: bool = peer
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM required_capability WHERE bucket_id=$1 AND feature='post_complete')",
					&[&bucket],
				)
				.await
				.unwrap()
				.get(0);
			let acknowledged: bool = db
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM hydra.snapshot_checkpoint_ack a CROSS JOIN publication_state s WHERE a.segment_applied_through>=s.last_sequence)",
					&[],
				)
				.await
				.unwrap()
				.get(0);
			if seen && acknowledged {
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await;
	stop.send(true).unwrap();
	tokio::time::timeout(Duration::from_secs(5), connector).await.unwrap().unwrap();
	server_stop.send(true).unwrap();
	tokio::time::timeout(Duration::from_secs(5), server).await.unwrap().unwrap().unwrap();
	assert!(
		result.is_ok(),
		"ordinary one-event batches must resume after the checkpoint, not repeat its covered prefix forever"
	);
	let c = db.pool.get().await.unwrap();
	let r=c.query_one("SELECT p.acked_seq,s.last_sequence,(SELECT max(segment_received_through) FROM hydra.snapshot_checkpoint_ack) FROM peer_state p CROSS JOIN publication_state s WHERE p.remote_site_id=$1", &[&peer.context.site]).await.unwrap();
	assert!(
		r.get::<_, i64>(0) < r.get::<_, i64>(1),
		"raw receipt must not be inflated to the snapshot checkpoint"
	);
	assert!(
		r.get::<_, Option<i64>>(2).is_some_and(|v| v >= r.get::<_, i64>(1)),
		"verified checkpoint delivery progress is separately durable"
	);
	assert!(
		c.query_one("SELECT hydra_background_allowed($1)", &[&bucket]).await.unwrap().get::<_, bool>(0),
		"a fully applied checkpoint must not leave background permanently paused behind fictional raw ACK debt"
	);
	drop(c);
	negative_controls(db, peer).await;
}

async fn negative_controls(db: &Database, peer: &Peer) {
	let c = db.pool.get().await.unwrap();
	c.execute(
		"UPDATE peer_state SET connector_until=clock_timestamp()-interval '1 second' WHERE remote_site_id=$1",
		&[&peer.context.site],
	)
	.await
	.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	drop(c);
	let owner = Uuid::new_v4();
	let token = p::connector::claim(&db.pool, peer.context.site, owner, Duration::from_secs(15))
		.await
		.unwrap()
		.unwrap();
	let c = peer.pool.get().await.unwrap();
	let cp = s3_hydra::recovery::frontier::checkpoint(&**c, db.context.site, epoch).await.unwrap().unwrap();
	drop(c);
	let mut rollback = cp.clone();
	rollback.segment_received_through = rollback.snapshot_received_through;
	rollback.segment_applied_through = rollback.snapshot_applied_through;
	let mut wrong_hash = cp.clone();
	wrong_hash.manifest_sha256[0] ^= 1;
	for (proof, code) in [(rollback, "REMOTE_CHECKPOINT_ROLLBACK"), (wrong_hash, "REMOTE_CHECKPOINT_UNKNOWN")] {
		let error = p::connector::acknowledge(
			&db.pool,
			peer.context.site,
			owner,
			token,
			p::connector::RemoteAck {
				epoch,
				received: 0,
				applied: 0,
				checkpoint: Some(&proof),
			},
		)
		.await
		.unwrap_err();
		assert_eq!(error, state::StateError::Peer(code));
	}
	let c = db.pool.get().await.unwrap();
	let r = c
		.query_one(
			"SELECT mode,acked_seq,(SELECT max(segment_received_through) FROM hydra.snapshot_checkpoint_ack) FROM peer_state WHERE remote_site_id=$1",
			&[&peer.context.site],
		)
		.await
		.unwrap();
	assert_eq!(r.get::<_, String>(0), "manual_rejoin_required");
	assert_eq!(
		r.get::<_, Option<i64>>(2),
		Some(cp.segment_received_through as i64),
		"rejected proofs cannot reduce durable checkpoint progress"
	);
}
