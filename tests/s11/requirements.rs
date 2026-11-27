use super::support::{Database, evidence};
use s3_hydra::replication::{self as p, apply, journal, receive};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn p11_returned_requirement_invalidates_only_when_union_grows() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let sender = db.context;
	let receiver = journal::Context {
		site: db.secondary,
		..db.context
	};
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'returned-requirement')", &[&bucket])
		.await
		.unwrap();
	for levels in [vec!["functional_positive"], vec!["functional_positive"], vec!["functional_positive_negative"]] {
		let event = Uuid::new_v4();
		let clock = p::clock::next(sender.site, event, None).unwrap();
		let payload = p::EventPayload {
			record: Some(p::event_payload::Record::CapabilityRequirement(p::CapabilityRequirement {
				bucket_id: bucket.as_bytes().to_vec(),
				capability: "reading".into(),
				operation: "GetObject".into(),
				required_evidence: levels.into_iter().map(str::to_owned).collect(),
				reason: "first_use".into(),
				first_seen_clock: Some(clock.clone()),
				..Default::default()
			})),
		};
		journal::append(&tx, sender, event, event, "capability_requirement", &payload, &clock, None)
			.await
			.unwrap();
	}
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&sender.site])
		.await
		.unwrap();
	drop(c);
	let Some(p::journal_result::Result::Batch(batch)) = journal::pull(&db.pool, epoch, 0, 100, 1048576).await.unwrap().result else {
		panic!()
	};
	receive::accept(&db.pool, receiver, sender.site, &batch, Duration::from_secs(86400))
		.await
		.unwrap();
	assert_eq!(apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap(), 3);
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT capability_generation::bigint FROM virtual_bucket WHERE id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, i64>(0),
		2,
		"invalidate only on a larger union"
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get::<_, i64>(0),
		3,
		"apply never echoes"
	);
	evidence("T11-AUTH:first-use-return");
}

#[tokio::test]
async fn p11_fact_revisions_do_not_roll_back_or_equivocate() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let clock = p::clock::next(db.context.site, Uuid::new_v4(), None).unwrap();
	let payload = p::EventPayload {
		record: Some(p::event_payload::Record::ReplicaUpdate(p::ReplicaUpdate {
			generation: 2,
			state: p::ReplicaState::ReplicaVerified as i32,
			clock: Some(clock.clone()),
			..Default::default()
		})),
	};
	assert!(p::facts::newer(&tx, db.context.site, "replica_update", "identity", 2, &payload).await.unwrap());
	assert!(!p::facts::newer(&tx, db.context.site, "replica_update", "identity", 2, &payload).await.unwrap());
	assert!(!p::facts::newer(&tx, db.context.site, "replica_update", "identity", 1, &payload).await.unwrap());
	let changed = p::EventPayload {
		record: Some(p::event_payload::Record::ReplicaUpdate(p::ReplicaUpdate {
			generation: 2,
			state: p::ReplicaState::ReplicaStale as i32,
			clock: Some(clock),
			..Default::default()
		})),
	};
	assert!(p::facts::newer(&tx, db.context.site, "replica_update", "identity", 2, &changed).await.is_err());
	evidence("T11-APPLY:same-revision-conflict");
	evidence("T11-CATALOG:stale-fact");
}

#[tokio::test]
async fn p11_delete_accepts_empty_object_properties() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'delete-properties')", &[&bucket])
		.await
		.unwrap();
	let id = Uuid::new_v4();
	let clock = p::clock::next(db.context.site, id, None).unwrap();
	let payload = p::EventPayload {
		record: Some(p::event_payload::Record::ObjectCommit(p::ObjectCommit {
			operation_id: id.as_bytes().to_vec(),
			revision_id: id.as_bytes().to_vec(),
			logical_version_id: Uuid::new_v4().as_bytes().to_vec(),
			bucket_id: bucket.as_bytes().to_vec(),
			object_key: b"deleted.jpg".to_vec(),
			kind: p::MutationKind::MutationDelete as i32,
			properties: vec![p::Property {
				name: "schemaVersion".into(),
				value: b"1".to_vec(),
			}],
			commit_clock: Some(clock),
			origin_site_id: db.context.site.as_bytes().to_vec(),
			policy_context_json: b"{}".to_vec(),
			fact_revision: 1,
			..Default::default()
		})),
	};
	let result = p::projections::apply(
		&tx,
		journal::Context {
			site: db.secondary,
			..db.context
		},
		&payload,
		1,
		Uuid::new_v4(),
	)
	.await;
	assert!(result.is_ok(), "delete has no payload properties: {result:?}");
	assert_eq!(
		tx.query_one("SELECT count(*) FROM delete_record WHERE delete_revision=$1", &[&id])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
}
