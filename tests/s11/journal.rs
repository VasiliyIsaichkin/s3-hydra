use super::support::{Database, evidence};
use prost::Message;
use s3_hydra::{
	replication::{self as p, batch_result::Result as Received, journal, journal_result::Result as Pulled, receive},
	state,
};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn p11_metadata_batches_stay_bounded() {
	let db = Database::fresh(true).await;
	let source = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost:11','https://localhost:11','budget','test','path')",&[&source]).await.unwrap();
	for index in 0..18 {
		let id = Uuid::new_v4();
		let clock = p::clock::next(db.context.site, id, None).unwrap();
		let payload = p::EventPayload {
			record: Some(p::event_payload::Record::CapabilityEvidence(p::CapabilityEvidence {
				source_id: source.as_bytes().to_vec(),
				config_generation: 0,
				credential_generation: 0,
				feature: format!("bounded-{index}"),
				operation: "GetObject".into(),
				state: "supported".into(),
				evidence_level: "functional_positive".into(),
				limits_json: b"{}".to_vec(),
				probe_version: "unit".into(),
				safe_reason: "x".repeat(100000),
				fact_revision: 1,
				clock: Some(clock.clone()),
				..Default::default()
			})),
		};
		journal::append(&tx, db.context, id, id, "capability_evidence", &payload, &clock, None)
			.await
			.unwrap();
	}
	tx.commit().await.unwrap();
	drop(c);
	let first = journal::publish(&db.pool, 100).await.unwrap();
	assert!(first.len() <= 10, "publisher must fetch a bounded byte batch from PG");
	while !journal::publish(&db.pool, 100).await.unwrap().is_empty() {}
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&db.context.site])
		.await
		.unwrap();
	drop(c);
	let receiver = journal::Context {
		site: db.secondary,
		..db.context
	};
	let mut after = 0;
	loop {
		let Some(Pulled::Batch(batch)) = journal::pull(&db.pool, epoch, after, 100, 1048576).await.unwrap().result else {
			panic!()
		};
		if batch.events.is_empty() {
			break;
		}
		assert!(batch.encoded_len() <= 1048576);
		after += batch.events.len() as u64;
		receive::accept(&db.pool, receiver, db.context.site, &batch, Duration::from_secs(86400))
			.await
			.unwrap();
	}
	let applied = p::apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap();
	assert!((1..=10).contains(&applied), "apply must not decode the full accumulated inbox at once");
	evidence("T11-FAILURE:budgets");
}

#[tokio::test]
async fn p11_atomic_formats_publication_and_legacy_immutability() {
	{
		let db = Database::fresh(false).await;
		let mut c = db.pool.get().await.unwrap();
		let tx = c.transaction().await.unwrap();
		let id = Uuid::new_v4();
		let producer = Uuid::new_v4();
		state::outbox::insert(
			&tx,
			&state::types::Event {
				id,
				producer,
				kind: "legacy-fixture",
				payload: b"immutable-legacy",
			},
		)
		.await
		.unwrap();
		tx.commit().await.unwrap();
		state::outbox::publish(&db.pool, 100).await.unwrap();
		let row = c
			.query_one(
				"SELECT o.payload,p.canonical_bytes,o.payload_format FROM outbox_event o JOIN published_event p USING(event_id) WHERE event_id=$1",
				&[&id],
			)
			.await
			.unwrap();
		assert_eq!(row.get::<_, Vec<u8>>(0), b"immutable-legacy");
		assert_eq!(row.get::<_, Vec<u8>>(1), b"immutable-legacy");
		assert_eq!(row.get::<_, String>(2), "legacy_json_v1");
		assert!(
			c.execute("UPDATE outbox_event SET payload='changed'::bytea WHERE event_id=$1", &[&id])
				.await
				.is_err()
		);
		evidence("T11-JOURNAL:legacy-bytes");
	}
	let db = Database::fresh(true).await;
	let mut slow = db.pool.get().await.unwrap();
	let pending = slow.transaction().await.unwrap();
	let abandoned = Uuid::new_v4();
	let (payload, clock) = db.payload(abandoned);
	journal::append(&pending, db.context, abandoned, abandoned, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	let mut fast = db.pool.get().await.unwrap();
	let tx = fast.transaction().await.unwrap();
	let committed = Uuid::new_v4();
	let (payload, clock) = db.payload(committed);
	journal::append(&tx, db.context, committed, committed, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(fast);
	let published = journal::publish(&db.pool, 100).await.unwrap();
	assert_eq!(published, vec![(committed, 1)]);
	pending.rollback().await.unwrap();
	drop(slow);
	evidence("T11-JOURNAL:rollback");
	evidence("T11-JOURNAL:commit-order");
	let next = Uuid::new_v4();
	let (payload, clock) = db.payload(next);
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	journal::append(&tx, db.context, next, next, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	let mut changed_clock = clock.clone();
	changed_clock.logical_counter += 1;
	assert!(
		journal::append(&tx, db.context, next, next, "capability_requirement", &payload, &changed_clock, None)
			.await
			.is_err(),
		"duplicate identity must retain its original envelope metadata"
	);
	journal::append(&tx, db.context, next, next, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let (a, b) = tokio::join!(journal::publish(&db.pool, 100), journal::publish(&db.pool, 100));
	let mut records = a.unwrap();
	records.extend(b.unwrap());
	assert_eq!(records, vec![(next, 2)]);
	evidence("T11-JOURNAL:two-publishers");
	let c = db.pool.get().await.unwrap();
	let count: i64 = c.query_one("SELECT count(*) FROM published_event", &[]).await.unwrap().get(0);
	assert_eq!(count, 2);
	let raw: Vec<u8> = c
		.query_one("SELECT canonical_bytes FROM published_event WHERE sequence=2", &[])
		.await
		.unwrap()
		.get(0);
	let decoded = p::wire::decode_event(&raw).unwrap().0;
	assert_eq!(decoded.event_id, next.as_bytes());
	assert_eq!(decoded.sequence, 2);
	drop(c);
	let c = db.owner.get().await.unwrap();
	c.execute("DELETE FROM published_event WHERE sequence=2", &[]).await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	drop(c);
	let result = journal::pull(&db.pool, epoch, 1, 100, 1048576).await.unwrap();
	assert!(matches!(result.result,Some(Pulled::Problem(p::JournalProblem {code,..})) if code=="RETAINED_GAP"));
	evidence("T11-RECEIVE:retained-gap");
}

#[tokio::test]
async fn p11_received_replay_reorder_and_integrity_gates() {
	let db = Database::fresh(true).await;
	for _ in 0..2 {
		let id = Uuid::new_v4();
		let (payload, clock) = db.payload(id);
		let mut c = db.pool.get().await.unwrap();
		let tx = c.transaction().await.unwrap();
		journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
			.await
			.unwrap();
		tx.commit().await.unwrap();
	}
	evidence("T11-RECEIVE:lost-ack");
	journal::publish(&db.pool, 100).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&db.context.site])
		.await
		.unwrap();
	drop(c);
	let pulled = journal::pull(&db.pool, epoch, 0, 100, 1048576).await.unwrap();
	let Some(Pulled::Batch(batch)) = pulled.result else {
		panic!("available committed prefix required")
	};
	assert_eq!(batch.events.len(), 2);
	let receiver = journal::Context {
		site: db.secondary,
		..db.context
	};
	let out_of_order = receive::accept(
		&db.pool,
		receiver,
		db.context.site,
		&p::EventBatch {
			events: vec![batch.events[1].clone()],
		},
		Duration::from_secs(14 * 86400),
	)
	.await
	.unwrap();
	assert!(matches!(out_of_order.result,Some(Received::Problem(p::JournalProblem {code,..})) if code=="OUT_OF_ORDER_RETRY"));
	evidence("T11-RECEIVE:reorder");
	for _ in 0..2 {
		let result = receive::accept(&db.pool, receiver, db.context.site, &batch, Duration::from_secs(14 * 86400))
			.await
			.unwrap();
		assert!(matches!(
			result.result,
			Some(Received::Ack(p::BatchAck {
				durable_received_through: 2,
				applied_through: 0,
				..
			}))
		));
	}
	evidence("T11-RECEIVE:duplicate");
	let c = db.pool.get().await.unwrap();
	assert_eq!(c.query_one("SELECT count(*) FROM inbox_event", &[]).await.unwrap().get::<_, i64>(0), 2);
	drop(c);
	let mut event = p::JournalEvent::decode(batch.events[0].as_slice()).unwrap();
	let mut payload = p::EventPayload::decode(event.payload_bytes.as_slice()).unwrap();
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut payload.record {
		v.reason = "history".into();
	}
	event.payload_bytes = payload.encode_to_vec();
	event.envelope_sha256 = p::wire::envelope_hash(&event).unwrap();
	let conflict = receive::accept(
		&db.pool,
		receiver,
		db.context.site,
		&p::EventBatch {
			events: vec![event.encode_to_vec()],
		},
		Duration::from_secs(14 * 86400),
	)
	.await
	.unwrap();
	assert!(matches!(conflict.result,Some(Received::Problem(p::JournalProblem {code,..})) if code=="CANONICAL_BYTES_CONFLICT"));
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
			.await
			.unwrap()
			.get::<_, String>(0),
		"manual_rejoin_required"
	);
	evidence("T11-RECEIVE:hash-conflict");
	drop(c);
	// Fresh origins keep independent persisted integrity gates. A 14d threshold
	// is checked before last_seen refresh, so reconnect cannot erase absence.
	for (name, mutated) in [("epoch", true), ("absence", false)] {
		let c = db.owner.get().await.unwrap();
		c.execute("UPDATE peer_state SET mode='connected',gate_reason=NULL,last_seen=CASE WHEN $2 THEN clock_timestamp() ELSE clock_timestamp()-interval '15 days' END WHERE remote_site_id=$1",&[&db.context.site,&mutated]).await.unwrap();
		drop(c);
		let mut envelope = p::JournalEvent::decode(batch.events[0].as_slice()).unwrap();
		if mutated {
			envelope.journal_epoch = Uuid::new_v4().as_bytes().to_vec();
			envelope.envelope_sha256 = p::wire::envelope_hash(&envelope).unwrap();
		}
		let result = receive::accept(
			&db.pool,
			receiver,
			db.context.site,
			&p::EventBatch {
				events: vec![envelope.encode_to_vec()],
			},
			Duration::from_secs(14 * 86400),
		)
		.await
		.unwrap();
		let Some(Received::Problem(problem)) = result.result else {
			panic!("persisted gate expected for {name}")
		};
		assert_eq!(problem.code, if mutated { "JOURNAL_EPOCH_MISMATCH" } else { "ABSENCE_THRESHOLD" });
		let c = db.pool.get().await.unwrap();
		assert_eq!(
			c.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
				.await
				.unwrap()
				.get::<_, String>(0),
			"manual_rejoin_required"
		);
	}
	evidence("T11-RECEIVE:epoch");
}
