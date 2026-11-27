use super::support::Database;
use prost::Message;
use s3_hydra::{
	recovery::{
		compaction,
		snapshot::{self, ExportRequest, Limits},
	},
	replication::{self as p, journal},
};
use uuid::Uuid;

#[tokio::test]
async fn p13_inbox_gc_retains_pending_facts_and_recognizes_old_duplicates() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	db.pool
		.get()
		.await
		.unwrap()
		.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'inbox-gc')", &[&bucket])
		.await
		.unwrap();
	let epoch = Uuid::new_v4();
	let mut events = Vec::new();
	for sequence in 1..=3 {
		let id = Uuid::new_v4();
		let (mut payload, _) = db.payload(id);
		if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut payload.record {
			v.first_seen_clock = Some(p::clock::next(db.secondary, id, None).unwrap());
			if sequence < 3 {
				v.bucket_id = bucket.as_bytes().to_vec();
			}
		}
		let mut e = p::JournalEvent {
			installation_id: db.context.installation.as_bytes().to_vec(),
			producer_site_id: db.secondary.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			sequence,
			event_id: id.as_bytes().to_vec(),
			schema_version: 3,
			min_reader_version: 3,
			payload_bytes: payload.encode_to_vec(),
			..Default::default()
		};
		e.envelope_sha256 = p::wire::envelope_hash(&e).unwrap();
		events.push(e.encode_to_vec());
	}
	let batch = p::EventBatch { events: events.clone() };
	p::receive::accept(&db.pool, db.context, db.secondary, &batch, std::time::Duration::from_secs(14 * 86400))
		.await
		.unwrap();
	p::apply::pending_batch(&db.pool, db.context, &db.keyring).await.unwrap();
	snapshot::export(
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
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE inbox_event SET received_at=clock_timestamp()-interval '15 days',applied_at=CASE WHEN state='applied' THEN clock_timestamp()-interval '15 days' END",
			&[],
		)
		.await
		.unwrap();
	let result = compaction::run(&db.pool, db.context, 100).await.unwrap();
	assert_eq!(result.deleted_inbox, 2, "only applied, covered, old transport bytes may be removed");
	let c = db.pool.get().await.unwrap();
	assert_eq!(c.query_one("SELECT count(*) FROM inbox_event", &[]).await.unwrap().get::<_, i64>(0), 1);
	assert_eq!(c.query_one("SELECT sequence FROM inbox_event", &[]).await.unwrap().get::<_, i64>(0), 3);
	drop(c);
	let repeated = p::receive::accept(
		&db.pool,
		db.context,
		db.secondary,
		&p::EventBatch {
			events: vec![events[0].clone()],
		},
		std::time::Duration::from_secs(14 * 86400),
	)
	.await
	.unwrap();
	assert!(
		matches!(repeated.result, Some(p::batch_result::Result::Ack(_))),
		"compaction must not turn a verified old duplicate into a false integrity error"
	);
	let mut changed = p::JournalEvent::decode(events[0].as_slice()).unwrap();
	let mut payload = p::EventPayload::decode(changed.payload_bytes.as_slice()).unwrap();
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = &mut payload.record {
		v.operation = "HeadObject".into();
	}
	changed.payload_bytes = payload.encode_to_vec();
	changed.envelope_sha256 = p::wire::envelope_hash(&changed).unwrap();
	let rejected = p::receive::accept(
		&db.pool,
		db.context,
		db.secondary,
		&p::EventBatch {
			events: vec![changed.encode_to_vec()],
		},
		std::time::Duration::from_secs(14 * 86400),
	)
	.await
	.unwrap();
	assert!(
		matches!(rejected.result, Some(p::batch_result::Result::Problem(_))),
		"a new valid hash cannot rewrite a compacted identity"
	);
}
#[tokio::test]
async fn p13_compaction_needs_applied_ack_snapshot_and_age_and_keeps_empty_floor() {
	compaction_case(false, false).await;
}

#[tokio::test]
async fn p13_compaction_pins_an_unfinished_journal_recovery_grant() {
	compaction_case(true, false).await;
}

#[tokio::test]
async fn p13_expired_journal_access_does_not_discard_unacknowledged_replay_obligations() {
	compaction_case(true, true).await;
}

pub(super) async fn seed_old(db: &Database, count: i64) -> Uuid {
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	for _ in 0..count {
		let id = Uuid::new_v4();
		let (payload, clock) = db.payload(id);
		journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
			.await
			.unwrap();
	}
	tx.commit().await.unwrap();
	drop(c);
	// Seed an already old immutable publication, rather than changing its timestamp
	// through a runtime UPDATE (the immutable guard correctly rejects that).
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let epoch: Uuid = tx.query_one("SELECT epoch FROM publication_state FOR UPDATE", &[]).await.unwrap().get(0);
	let rows = tx
		.query(
			"SELECT event_id,payload,payload_hash::bytea,wire_schema,min_reader FROM outbox_event ORDER BY enqueue_order",
			&[],
		)
		.await
		.unwrap();
	for (i, row) in rows.iter().enumerate() {
		let id: Uuid = row.get(0);
		let sequence = i as i64 + 1;
		let mut event = p::JournalEvent {
			installation_id: db.context.installation.as_bytes().to_vec(),
			producer_site_id: db.context.site.as_bytes().to_vec(),
			journal_epoch: epoch.as_bytes().to_vec(),
			sequence: sequence as u64,
			event_id: id.as_bytes().to_vec(),
			schema_version: row.get::<_, i32>(3) as u32,
			min_reader_version: row.get::<_, i32>(4) as u32,
			payload_bytes: row.get(1),
			..Default::default()
		};
		event.envelope_sha256 = p::wire::envelope_hash(&event).unwrap();
		tx.execute("INSERT INTO published_event(epoch,sequence,event_id,canonical_bytes,payload_hash,published_at,payload_format,envelope_hash) VALUES($1,$2,$3,$4,$5,clock_timestamp()-interval '15 days','protobuf_event_v1',$6)",&[&epoch,&sequence,&id,&event.encode_to_vec(),&row.get::<_,Vec<u8>>(2),&event.envelope_sha256]).await.unwrap();
		tx.execute(
			"UPDATE outbox_event SET publication_seq=$2,created_at=clock_timestamp()-interval '15 days' WHERE event_id=$1",
			&[&id, &sequence],
		)
		.await
		.unwrap();
	}
	tx.execute("UPDATE publication_state SET last_sequence=$1", &[&count]).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	epoch
}

#[tokio::test]
async fn p13_compacted_clock_watermark_survives_restart_without_reusing_an_old_clock() {
	let db = Database::fresh(true).await;
	seed_old(&db, 2).await;
	let c = db.pool.get().await.unwrap();
	let row = c
		.query_one(
			"SELECT (event_clock).utc_ms,(event_clock).logical_counter FROM outbox_event ORDER BY (event_clock).utc_ms DESC,(event_clock).logical_counter DESC LIMIT 1",
			&[],
		)
		.await
		.unwrap();
	let previous = (row.get::<_, i64>(0), row.get::<_, i64>(1));
	drop(c);
	snapshot::export(
		&db.pool,
		&ExportRequest {
			context: db.context,
			operation: Uuid::new_v4(),
			recipient: db.secondary,
			worker: Uuid::new_v4(),
			limits: Default::default(),
		},
	)
	.await
	.unwrap();
	db.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE peer_state SET acked_seq=2,remote_applied_seq=2", &[])
		.await
		.unwrap();
	assert_eq!(compaction::run(&db.pool, db.context, 100).await.unwrap().deleted_outbox, 2);
	let c = db.pool.get().await.unwrap();
	let floor = c
		.query_one(
			"SELECT clock_ms,clock_counter FROM hydra.journal_floor WHERE producer_site=$1",
			&[&db.context.site],
		)
		.await
		.unwrap();
	assert_eq!((floor.get::<_, i64>(0), floor.get::<_, i64>(1)), previous);
	let future = previous.0 + 3_600_000;
	// A prior accepted skewed clock is retained without its transport payload.
	c.execute(
		"UPDATE hydra.journal_floor SET clock_ms=$1,clock_counter=42 WHERE producer_site=$2",
		&[&future, &db.context.site],
	)
	.await
	.unwrap();
	drop(c);
	let path = std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap();
	let config = s3_hydra::runtime::config::Config::parse(&std::fs::read_to_string(&path).unwrap()).unwrap();
	let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_s3-hydra"));
	command
		.args(["bootstrap-admin", "--config", &path])
		.env(&config.bootstrap.login_env, format!("p13-hlc-{}", Uuid::new_v4().simple()))
		.env(&config.bootstrap.password_env, "P13-clock-child-password-canary-long")
		.kill_on_drop(true);
	#[cfg(windows)]
	command.creation_flags(0x08000000);
	let output = tokio::time::timeout(std::time::Duration::from_secs(30), command.output())
		.await
		.unwrap()
		.unwrap();
	assert!(output.status.success(), "fresh process bootstrap must succeed using the retained clock");
	let row = db
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT min((event_clock).utc_ms),min((event_clock).logical_counter) FROM outbox_event WHERE payload_format='protobuf_event_v1'",
			&[],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, Option<i64>>(0), Some(future));
	assert!(
		row.get::<_, Option<i64>>(1).is_some_and(|value| value > 42),
		"new process must not reuse a compacted logical clock"
	);
}

async fn compaction_case(pin_journal: bool, expire: bool) {
	let db = Database::fresh(true).await;
	let epoch = seed_old(&db, 2).await;
	assert_eq!(compaction::run(&db.pool, db.context, 100).await.unwrap().deleted_outbox, 0, "no semantic base");
	snapshot::export(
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
	let c = db.pool.get().await.unwrap();
	c.execute("UPDATE peer_state SET acked_seq=2,remote_applied_seq=2", &[]).await.unwrap();
	drop(c);
	assert!(
		compaction::run_with_retention(&db.pool, db.context, 100, std::time::Duration::from_secs(13 * 86400))
			.await
			.is_err()
	);
	assert_eq!(
		compaction::run_with_retention(&db.pool, db.context, 100, std::time::Duration::from_secs(31 * 86400))
			.await
			.unwrap()
			.deleted_outbox,
		0,
		"configured retention is enforced"
	);
	let c = db.pool.get().await.unwrap();
	c.execute("UPDATE peer_state SET remote_applied_seq=0", &[]).await.unwrap();
	drop(c);
	assert_eq!(
		compaction::run(&db.pool, db.context, 100).await.unwrap().deleted_outbox,
		0,
		"received ACK is not applied"
	);
	db.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE peer_state SET remote_applied_seq=1", &[])
		.await
		.unwrap();
	if pin_journal {
		db.pool.get().await.unwrap().execute("UPDATE peer_state SET acked_seq=0", &[]).await.unwrap();
		let request = p::RecoveryControlRequest {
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
		let grant = s3_hydra::recovery::peer_control::offer(&db.pool, db.context, db.secondary, &request)
			.await
			.unwrap();
		if expire {
			db.pool
				.get()
				.await
				.unwrap()
				.execute("UPDATE hydra.journal_recovery_grant SET expires_at=clock_timestamp()-interval '1 second'", &[])
				.await
				.unwrap();
		}
		db.pool.get().await.unwrap().execute("UPDATE peer_state SET acked_seq=2", &[]).await.unwrap();
		assert_eq!(
			compaction::run(&db.pool, db.context, 100).await.unwrap().deleted_outbox,
			0,
			"an issued journal recovery must retain its exact replay range even if older transport ACKs allow GC"
		);
		if expire {
			assert_eq!(
				s3_hydra::recovery::peer_control::offer(&db.pool, db.context, db.secondary, &request)
					.await
					.expect("same decision can renew its retained range")
					.grant_id,
				grant.grant_id
			);
		}
		let complete = p::RecoveryControlRequest {
			request_journal: false,
			grant_id: grant.grant_id,
			s3_reconciled: true,
			complete: true,
			..request
		};
		assert!(
			s3_hydra::recovery::peer_control::push(
				&db.pool,
				db.context,
				db.secondary,
				&complete,
				std::time::Duration::from_secs(14 * 86400),
				&db.keyring
			)
			.await
			.unwrap()
			.completed
		);
	}
	let first = compaction::run(&db.pool, db.context, 100).await.unwrap();
	assert_eq!((first.deleted_outbox, first.retained_floor), (1, 2));
	db.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE peer_state SET remote_applied_seq=2", &[])
		.await
		.unwrap();
	let last = compaction::run(&db.pool, db.context, 100).await.unwrap();
	assert_eq!((last.deleted_outbox, last.retained_floor), (1, 3));
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT last_sequence FROM publication_state", &[]).await.unwrap().get::<_, i64>(0),
		2
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM hydra.compact_event_identity", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		2
	);
	drop(c);
	let pulled = journal::pull(&db.pool, epoch, 0, 100, p::wire::MAX_MESSAGE - 16).await.unwrap();
	let Some(p::journal_result::Result::Problem(problem)) = pulled.result else {
		panic!("old cursor must require recovery")
	};
	assert_eq!(problem.code, "RETAINED_GAP");
	assert_eq!(problem.oldest_available_sequence, 3);
	assert_eq!(
		compaction::run(&db.pool, db.context, 100).await.unwrap().retained_floor,
		3,
		"empty log must not reset floor to1"
	);
}
