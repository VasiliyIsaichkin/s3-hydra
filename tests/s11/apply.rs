use super::support::{Database, evidence};
use s3_hydra::replication::{self as p, apply, journal, receive};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn p11_dependency_groups_and_frontiers() {
	let db = Database::fresh(true).await;
	let action = Uuid::new_v4();
	let clock = p::clock::next(db.context.site, action, None).unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	for (index, (field, value)) in [
		("client_auth_mode", serde_json::json!("own_only")),
		("public_revision", serde_json::json!(Uuid::new_v4())),
	]
	.into_iter()
	.enumerate()
	{
		let payload = p::EventPayload {
			record: Some(p::event_payload::Record::ConfigMutation(p::ConfigMutation {
				action_id: action.as_bytes().to_vec(),
				entity_id: db.context.installation.as_bytes().to_vec(),
				entity_type: "settings".into(),
				field_path: field.into(),
				clock: Some(clock.clone()),
				value: Some(p::config_mutation::Value::ValidatedJson(serde_json::to_vec(&value).unwrap())),
				action_group_index: index as u32,
				action_group_count: 2,
				entity_generation: 1,
				..Default::default()
			})),
		};
		journal::append(&tx, db.context, Uuid::new_v4(), action, "config_mutation", &payload, &clock, Some(action))
			.await
			.unwrap();
	}
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&db.context.site])
		.await
		.unwrap();
	drop(c);
	let Some(p::journal_result::Result::Batch(first)) = journal::pull(&db.pool, epoch, 0, 100, 1048576).await.unwrap().result else {
		panic!()
	};
	let receiver = journal::Context {
		site: db.secondary,
		..db.context
	};
	receive::accept(&db.pool, receiver, db.context.site, &first, Duration::from_secs(86400))
		.await
		.unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let id = Uuid::new_v4();
	let (payload, clock) = db.payload(id);
	journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let Some(p::journal_result::Result::Batch(next)) = journal::pull(&db.pool, epoch, 2, 100, 1048576).await.unwrap().result else {
		panic!()
	};
	let holder = db.owner.get().await.unwrap();
	holder.query_one("SELECT pg_advisory_lock(3829910763)", &[]).await.unwrap();
	let apply = apply::pending_batch(&db.pool, receiver, &db.keyring);
	let receive = async {
		let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
		loop {
			let c = db.pool.get().await.unwrap();
			let blocked: bool = c
				.query_one("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted)", &[])
				.await
				.unwrap()
				.get(0);
			drop(c);
			if blocked {
				break;
			}
			assert!(tokio::time::Instant::now() < deadline, "apply must reach the management barrier");
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		let result = tokio::time::timeout(
			Duration::from_millis(600),
			receive::accept(&db.pool, receiver, db.context.site, &next, Duration::from_secs(86400)),
		)
		.await;
		holder.query_one("SELECT pg_advisory_unlock(3829910763)", &[]).await.unwrap();
		let result = result.expect("durable receive must not wait for config apply").unwrap();
		assert!(matches!(
			result.result,
			Some(p::batch_result::Result::Ack(p::BatchAck {
				durable_received_through: 3,
				applied_through: 0,
				..
			}))
		));
	};
	let (applied, ()) = tokio::join!(apply, receive);
	assert_eq!(applied.unwrap(), 2);
	evidence("T11-APPLY:received-vs-applied");
	evidence("T11-APPLY:independent-progress");
	drop(holder);
	// A dependency after the first100 pending rows must still be selected. The
	// applied cursor remains a prefix, although the late revision is already usable.
	let bucket = Uuid::new_v4();
	let missing = Uuid::new_v4();
	let revision = Uuid::new_v4();
	let key = b"later.jpg".to_vec();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'later-dependency')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	for index in 0..104 {
		let event = Uuid::new_v4();
		let clock = p::clock::next(db.context.site, event, None).unwrap();
		let record = if index == 0 {
			p::event_payload::Record::HeadProjection(p::HeadProjection {
				bucket_id: bucket.as_bytes().to_vec(),
				object_key: key.clone(),
				head_revision_id: revision.as_bytes().to_vec(),
				fact_revision: 1,
				state: "live".into(),
				dependencies: vec![p::FactDependency {
					kind: "object_commit".into(),
					identity: revision.to_string(),
					revision: 1,
					producer_site_id: vec![],
				}],
				clock: Some(clock.clone()),
				..Default::default()
			})
		} else if index == 103 {
			p::event_payload::Record::ObjectCommit(p::ObjectCommit {
				operation_id: event.as_bytes().to_vec(),
				revision_id: revision.as_bytes().to_vec(),
				logical_version_id: Uuid::new_v4().as_bytes().to_vec(),
				bucket_id: bucket.as_bytes().to_vec(),
				object_key: key.clone(),
				kind: p::MutationKind::MutationPut as i32,
				origin_site_id: db.context.site.as_bytes().to_vec(),
				commit_clock: Some(clock.clone()),
				properties: vec![p::Property {
					name: "metadata".into(),
					value: b"{}".to_vec(),
				}],
				fact_revision: 1,
				history_order: 1,
				policy_context_json: b"{}".to_vec(),
				..Default::default()
			})
		} else {
			p::event_payload::Record::CapabilityRequirement(p::CapabilityRequirement {
				bucket_id: missing.as_bytes().to_vec(),
				capability: "reading".into(),
				operation: "GetObject".into(),
				required_evidence: vec!["functional_positive".into()],
				reason: "first_use".into(),
				first_seen_clock: Some(clock.clone()),
				..Default::default()
			})
		};
		let payload = p::EventPayload { record: Some(record) };
		journal::append(&tx, db.context, event, event, p::receive::kind(&payload), &payload, &clock, None)
			.await
			.unwrap();
	}
	tx.commit().await.unwrap();
	drop(c);
	while !journal::publish(&db.pool, 100).await.unwrap().is_empty() {}
	let mut after = 3;
	loop {
		let Some(p::journal_result::Result::Batch(batch)) = journal::pull(&db.pool, epoch, after, 100, 1048576).await.unwrap().result else {
			panic!()
		};
		if batch.events.is_empty() {
			break;
		}
		after += batch.events.len() as u64;
		receive::accept(&db.pool, receiver, db.context.site, &batch, Duration::from_secs(86400))
			.await
			.unwrap();
	}
	apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap();
	apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert!(
		c.query_one("SELECT EXISTS(SELECT 1 FROM object_revision WHERE id=$1)", &[&revision])
			.await
			.unwrap()
			.get::<_, bool>(0),
		"late dependency must pass unrelated pending gaps"
	);
	assert_eq!(
		c.query_one("SELECT applied_seq::bigint FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
			.await
			.unwrap()
			.get::<_, i64>(0),
		2
	);
	c.execute("UPDATE inbox_event SET lease_until=NULL WHERE state='pending_dependency'", &[])
		.await
		.unwrap();
	drop(c);
	apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT head_revision_id FROM object_head WHERE bucket_id=$1 AND key_bytes=$2", &[&bucket, &key])
			.await
			.unwrap()
			.get::<_, Uuid>(0),
		revision
	);
	evidence("T11-APPLY:later-dependency");
}
