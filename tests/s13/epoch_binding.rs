use super::support::Database;
use prost::Message;
use s3_hydra::{
	recovery::{operations, peer_control, snapshot},
	replication::{self as p, wire},
};
use uuid::Uuid;

fn foreign_batch(db: &Database, epoch: Uuid) -> p::EventBatch {
	let action = Uuid::new_v4();
	let (mut payload, _) = db.payload(action);
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut payload.record {
		v.first_seen_clock = Some(p::clock::next(db.secondary, action, None).unwrap());
	}
	let mut event = p::JournalEvent {
		installation_id: db.context.installation.as_bytes().to_vec(),
		producer_site_id: db.secondary.as_bytes().to_vec(),
		journal_epoch: epoch.as_bytes().to_vec(),
		sequence: 1,
		event_id: action.as_bytes().to_vec(),
		schema_version: 3,
		min_reader_version: 3,
		payload_bytes: payload.encode_to_vec(),
		envelope_sha256: Vec::new(),
	};
	event.envelope_sha256 = wire::envelope_hash(&event).unwrap();
	p::EventBatch {
		events: vec![event.encode_to_vec()],
	}
}

#[tokio::test]
async fn p13_snapshot_recovery_binds_the_first_batch_to_the_declared_recipient_epoch() {
	let (db, manifest, _) = super::transfer::fixture().await;
	let recipient_epoch = Uuid::new_v4();
	let operation = Uuid::new_v4();
	let offer = p::RecoveryControlRequest {
		installation_id: db.context.installation.as_bytes().to_vec(),
		sender_site_id: db.secondary.as_bytes().to_vec(),
		recovery_operation_id: operation.as_bytes().to_vec(),
		decision_generation: 1,
		request_snapshot: true,
		recipient_journal_epoch: recipient_epoch.as_bytes().to_vec(),
		..Default::default()
	};
	peer_control::offer(&db.pool, db.context, db.secondary, &offer).await.unwrap();
	let owner = operations::claim(&db.pool, Uuid::new_v4()).await.unwrap().unwrap();
	let grant = snapshot::grant::issue(
		&db.pool,
		db.context,
		Uuid::from_slice(&manifest.snapshot_id).unwrap(),
		operation,
		db.secondary,
		1,
	)
	.await
	.unwrap();
	operations::advance(
		&db.pool,
		&owner,
		"complete",
		&serde_json::json!({"grantId":grant,"snapshotId":Uuid::from_slice(&manifest.snapshot_id).unwrap()}),
	)
	.await
	.unwrap();
	let c = db.pool.get().await.unwrap();
	assert!(
		c.query_one("SELECT remote_epoch IS NULL FROM peer_state WHERE remote_site_id=$1", &[&db.secondary])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	drop(c);
	let request = p::RecoveryControlRequest {
		installation_id: db.context.installation.as_bytes().to_vec(),
		sender_site_id: db.secondary.as_bytes().to_vec(),
		recovery_operation_id: operation.as_bytes().to_vec(),
		grant_id: grant.as_bytes().to_vec(),
		snapshot_id: manifest.snapshot_id.clone(),
		decision_generation: 1,
		recipient_generation: 2,
		recipient_journal_epoch: recipient_epoch.as_bytes().to_vec(),
		recovery_batch: Some(foreign_batch(&db, Uuid::new_v4())),
		..Default::default()
	};
	assert!(
		peer_control::push(
			&db.pool,
			db.context,
			db.secondary,
			&request,
			std::time::Duration::from_secs(14 * 86400),
			&db.keyring
		)
		.await
		.is_err(),
		"a valid envelope hash does not authorize another journal epoch"
	);
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT gate_reason FROM peer_state WHERE remote_site_id=$1", &[&db.secondary])
			.await
			.unwrap()
			.get::<_, Option<String>>(0)
			.as_deref(),
		Some("RECOVERY_RECIPIENT_EPOCH_MISMATCH")
	);
	assert!(
		c.query_one(
			"SELECT remote_epoch IS NULL AND received_seq=0 FROM peer_state WHERE remote_site_id=$1",
			&[&db.secondary]
		)
		.await
		.unwrap()
		.get::<_, bool>(0),
		"rejection precedes any inbox/apply state change"
	);
}
