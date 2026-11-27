use super::support::Database;
use prost::Message;
use s3_hydra::replication::{self as p, heads};
use uuid::Uuid;

#[tokio::test]
async fn p12_resolution_before_its_policy_can_become_current_and_settle() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let bucket = Uuid::new_v4();
	let key = b"future-policy.jpg";
	let a = Uuid::new_v4();
	let b = Uuid::new_v4();
	let future = Uuid::new_v4();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-future-policy')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','on')",
		&[&bucket],
	)
	.await
	.unwrap();
	for (id, site, utc) in [(a, db.context.site, 10i64), (b, db.secondary, 20)] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,logical_last_modified,clock) VALUES($1,$2,$3,$4,$1,'put',$5,clock_timestamp(),ROW($6::bigint,0::bigint,$5,$1)::action_clock)",&[&id,&bucket,&&key[..],&vec![0u8;32],&site,&utc]).await.unwrap();
	}
	tx.batch_execute("SAVEPOINT future_view").await.unwrap();
	tx.execute("UPDATE virtual_bucket SET policy_revision=$2 WHERE id=$1", &[&bucket, &future])
		.await
		.unwrap();
	tx.execute("UPDATE bucket_policy SET conflict_mode='time_order' WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap();
	assert_eq!(heads::merge(&tx, db.context, bucket, key, &[a, b]).await.unwrap(), b);
	let bytes: Vec<u8> = tx
		.query_one("SELECT payload FROM outbox_event WHERE event_type='head_resolution' LIMIT 1", &[])
		.await
		.unwrap()
		.get(0);
	let Some(p::event_payload::Record::HeadResolution(mut proposal)) = p::EventPayload::decode(bytes.as_slice()).unwrap().record else {
		panic!("resolution")
	};
	proposal.selection_clock.as_mut().unwrap().site_id = db.secondary.as_bytes().to_vec();
	let id = Uuid::from_slice(&proposal.resolution_id).unwrap();
	tx.batch_execute("ROLLBACK TO SAVEPOINT future_view").await.unwrap();
	p::resolution::apply(&tx, db.context, &proposal).await.unwrap();
	assert!(
		tx.query_one("SELECT superseded FROM head_resolution WHERE resolution_id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	tx.execute("UPDATE virtual_bucket SET policy_revision=$2 WHERE id=$1", &[&bucket, &future])
		.await
		.unwrap();
	tx.execute("UPDATE bucket_policy SET conflict_mode='time_order' WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap();
	assert_eq!(heads::merge(&tx, db.context, bucket, key, &[b, a]).await.unwrap(), b);
	assert!(
		!tx.query_one("SELECT superseded FROM head_resolution WHERE resolution_id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, bool>(0),
		"a proposal received before its policy must be activated when it becomes the current decision"
	);
	for site in [db.context.site, db.secondary] {
		p::resolution::acknowledge(&tx, db.context, id, site).await.unwrap();
	}
	assert!(
		tx.query_one("SELECT settled FROM head_resolution WHERE resolution_id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
}

#[tokio::test]
async fn p12_exact_version_deletion_reveals_survivor_without_resurrection() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let key = b"removed-version.jpg".to_vec();
	let [first, latest, removed] = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-removed')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'time_order','on')",
		&[&bucket],
	)
	.await
	.unwrap();
	for (revision, kind, parents, time) in [
		(first, "put", vec![], 10i64),
		(latest, "put", vec![first], 20),
		(removed, "delete_version", vec![latest], 30),
	] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,parent_revision_ids,origin_site,logical_last_modified,clock) VALUES($1,$2,$3,$4,$1,$5,$6,$7,clock_timestamp(),ROW($8::bigint,0::bigint,$7,$1)::action_clock)", &[&revision,&bucket,&key,&vec![0u8;32],&kind,&parents,&db.context.site,&time]).await.unwrap();
		if kind == "put" {
			tx.execute(
				"INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id) VALUES($1,$2,$3,$4)",
				&[&revision, &bucket, &key, &revision.to_string()],
			)
			.await
			.unwrap();
		}
	}
	tx.execute(
		"UPDATE object_version SET logical_removed_at=clock_timestamp(),removed_at=clock_timestamp() WHERE revision_id=$1",
		&[&latest],
	)
	.await
	.unwrap();
	assert_eq!(
		heads::merge(&tx, db.context, bucket, &key, &[removed]).await.unwrap(),
		first,
		"a removed latest version must expose the surviving payload, never the deletion operation or removed bytes"
	);
	let frontier: Vec<Uuid> = tx
		.query_one("SELECT causal_frontier FROM object_head WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap()
		.get(0);
	assert_eq!(frontier, vec![removed], "the next write must still depend on knowledge of exact deletion");
	tx.execute(
		"UPDATE object_version SET logical_removed_at=clock_timestamp(),removed_at=clock_timestamp() WHERE revision_id=$1",
		&[&first],
	)
	.await
	.unwrap();
	assert_eq!(heads::merge(&tx, db.context, bucket, &key, &[removed]).await.unwrap(), removed);
	assert_eq!(
		tx.query_one("SELECT state FROM object_head WHERE bucket_id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, String>(0),
		"deleted",
		"no remaining payload is absence, never a live deletion record"
	);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_resolution_receipt_cannot_regress_after_reordered_delivery() {
	use prost::Message;
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let key = b"receipt.jpg".to_vec();
	let [a, b] = [Uuid::new_v4(), Uuid::new_v4()];
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-receipts')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	for id in [a, b] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,logical_last_modified) VALUES($1,$2,$3,$4,$1,'put',$5,clock_timestamp())", &[&id,&bucket,&key,&vec![0u8;32],&db.context.site]).await.unwrap();
	}
	heads::merge(&tx, db.context, bucket, &key, &[a, b]).await.unwrap();
	let r = tx
		.query_one("SELECT resolution_id,covered_hash,policy_bytes FROM head_resolution", &[])
		.await
		.unwrap();
	let resolution: Uuid = r.get(0);
	let epoch = Uuid::new_v4();
	for sequence in [9, 2] {
		p::resolution::receipt(
			&tx,
			db.context,
			&p::ResolutionReceipt {
				resolution_id: resolution.as_bytes().to_vec(),
				site_id: db.secondary.as_bytes().to_vec(),
				covered_set_sha256: r.get(1),
				observed_policy: Some(p::PolicyContext::decode(r.get::<_, Vec<u8>>(2).as_slice()).unwrap()),
				clock: Some(p::Clock {
					site_id: db.secondary.as_bytes().to_vec(),
					..Default::default()
				}),
				applied_frontier: vec![p::OriginPosition {
					site_id: db.secondary.as_bytes().to_vec(),
					journal_epoch: epoch.as_bytes().to_vec(),
					sequence,
				}],
			},
		)
		.await
		.unwrap();
	}
	let bytes: Vec<u8> = tx
		.query_one(
			"SELECT frontiers FROM head_resolution_receipt WHERE resolution_id=$1 AND site_id=$2",
			&[&resolution, &db.secondary],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(p::ResolutionReceipt::decode(bytes.as_slice()).unwrap().applied_frontier[0].sequence, 9);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_heads_merge_and_remote_execution_are_idempotent() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let a = Uuid::new_v4();
	let b = Uuid::new_v4();
	let key = b"photo.jpg".to_vec();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-heads')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	for (revision, site, utc) in [(a, db.context.site, 10i64), (b, db.secondary, 20)] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,clock,logical_last_modified) VALUES($1,$2,$3,$4,$1,'put',$5,ROW($6::bigint,0::bigint,$5,$1)::action_clock,to_timestamp($6::double precision/1000))",&[&revision,&bucket,&key,&vec![1u8;32],&site,&utc]).await.unwrap();
	}
	assert_eq!(heads::merge(&tx, db.context, bucket, &key, &[b, a]).await.unwrap(), a);
	assert_eq!(heads::merge(&tx, db.context, bucket, &key, &[a, b]).await.unwrap(), a);
	assert_eq!(tx.query_one("SELECT count(*) FROM revision_execution", &[]).await.unwrap().get::<_, i64>(0), 1);
	tx.execute("UPDATE bucket_policy SET conflict_mode='time_order' WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap();
	assert_eq!(heads::merge(&tx, db.context, bucket, &key, &[b, a]).await.unwrap(), b);
	let row = tx
		.query_one(
			"SELECT r.origin_site,h.causal_frontier FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1",
			&[&bucket],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, Uuid>(0), db.secondary);
	assert_eq!(row.get::<_, Vec<Uuid>>(1).len(), 2);
	assert_eq!(
		tx.query_one("SELECT count(*) FROM object_revision", &[]).await.unwrap().get::<_, i64>(0),
		2,
		"selection must not fabricate a user PUT"
	);
	assert_eq!(
		tx.query_one("SELECT count(*) FROM operation WHERE result_revision_id=$1", &[&b])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	let _ = p::wire::PROTOCOL_VERSION;
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_nonprimary_head_is_reduced_instead_of_quarantined() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let a = Uuid::new_v4();
	let b = Uuid::new_v4();
	let key = b"branch.jpg".to_vec();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-projection')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	for (revision, site, utc) in [(a, db.context.site, 10i64), (b, db.secondary, 20)] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,clock,logical_last_modified) VALUES($1,$2,$3,$4,$1,'put',$5,ROW($6::bigint,0::bigint,$5,$1)::action_clock,to_timestamp($6::double precision/1000))",&[&revision,&bucket,&key,&vec![1u8;32],&site,&utc]).await.unwrap();
	}
	heads::merge(&tx, db.context, bucket, &key, &[a]).await.unwrap();
	let payload = p::EventPayload {
		record: Some(p::event_payload::Record::HeadProjection(p::HeadProjection {
			bucket_id: bucket.as_bytes().to_vec(),
			object_key: key.clone(),
			fact_revision: 1,
			head_revision_id: b.as_bytes().to_vec(),
			state: "live".into(),
			contract_version: 2,
			clock: Some(p::Clock {
				utc_ms: 20,
				logical_counter: 0,
				site_id: db.secondary.as_bytes().to_vec(),
				action_id: b.as_bytes().to_vec(),
			}),
			..Default::default()
		})),
	};
	p::projections::apply(&tx, db.context, &payload, 1, Uuid::new_v4()).await.unwrap();
	let row = tx
		.query_one("SELECT head_revision_id,state,causal_frontier FROM object_head WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap();
	assert_eq!(row.get::<_, Uuid>(0), a);
	assert_eq!(
		row.get::<_, String>(1),
		"live",
		"ordinary concurrent history must not remain an unresolved P11 conflict"
	);
	assert_eq!(row.get::<_, Vec<Uuid>>(2).len(), 2);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_local_successor_covers_every_known_branch() {
	use s3_hydra::state::{
		operations,
		types::{ObjectKey, OperationKind, Prepare},
	};
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let a = Uuid::new_v4();
	let b = Uuid::new_v4();
	let key = b"successor.jpg".to_vec();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-successor')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	for (revision, site) in [(a, db.context.site), (b, db.secondary)] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,logical_last_modified) VALUES($1,$2,$3,$4,$1,'put',$5,clock_timestamp())",&[&revision,&bucket,&key,&vec![1u8;32],&site]).await.unwrap();
	}
	heads::merge(&tx, db.context, bucket, &key, &[a, b]).await.unwrap();
	let parents: Vec<Uuid> = tx
		.query_one("SELECT causal_frontier FROM object_head WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap()
		.get(0);
	tx.commit().await.unwrap();
	drop(c);
	let request = Prepare {
		id: Uuid::new_v4(),
		bucket,
		key: ObjectKey::new(key).unwrap(),
		site: db.context.site,
		owner: Uuid::new_v4(),
		kind: OperationKind::Put,
		request_digest: [1; 32],
		expected_parents: parents,
	};
	assert!(
		operations::prepare(&db.pool, &request, 1000).await.is_ok(),
		"a successor must reference the full known frontier"
	);
}

#[tokio::test]
async fn p12_version_cursor_keeps_equal_orders() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let key = b"same-order.jpg";
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-cursor')", &[&bucket])
		.await
		.unwrap();
	let revisions = [Uuid::from_u128(10), Uuid::from_u128(11), Uuid::from_u128(12)];
	for revision in revisions {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,logical_order,logical_last_modified,origin_site) VALUES($1,$2,$3,$4,$1,'put',7,clock_timestamp(),$5)",&[&revision,&bucket,&&key[..],&vec![0u8;32],&db.context.site]).await.unwrap();
		tx.execute(
			"INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id) VALUES($1,$2,$3,$4)",
			&[&revision, &bucket, &&key[..], &revision.to_string()],
		)
		.await
		.unwrap();
	}
	let mut cursor = None;
	let mut visited = Vec::new();
	for _ in 0..4 {
		let rows = s3_hydra::state::versions::page(&*tx, bucket, key, cursor.is_none(), cursor, b"", None)
			.await
			.unwrap();
		let Some(row) = rows.first() else { break };
		let id: Uuid = row.get(8);
		visited.push(id);
		cursor = Some((row.get(1), id));
	}
	assert_eq!(visited, revisions);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_concurrent_null_versions_follow_selection_without_replay() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let key = b"null.jpg".to_vec();
	let a = Uuid::new_v4();
	let b = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-null')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	for (revision, site, utc) in [(a, db.context.site, 10i64), (b, db.secondary, 20)] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,logical_last_modified,clock) VALUES($1,$2,$3,$4,$1,'put',$5,clock_timestamp(),ROW($6::bigint,0::bigint,$5,$1)::action_clock)",&[&revision,&bucket,&key,&vec![0u8;32],&site,&utc]).await.unwrap();
		let p = p::EventPayload {
			record: Some(p::event_payload::Record::VersionProjection(p::VersionProjection {
				revision_id: revision.as_bytes().to_vec(),
				wire_version_id: "null".into(),
				fact_revision: 1,
				contract_version: 2,
				clock: Some(p::Clock {
					utc_ms: utc,
					site_id: site.as_bytes().to_vec(),
					action_id: revision.as_bytes().to_vec(),
					..Default::default()
				}),
				..Default::default()
			})),
		};
		p::projections::apply(&tx, db.context, &p, 1, Uuid::new_v4()).await.unwrap();
	}
	heads::merge(&tx, db.context, bucket, &key, &[a, b]).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT revision_id FROM object_version WHERE bucket_id=$1 AND removed_at IS NULL", &[&bucket])
			.await
			.unwrap()
			.get::<_, Uuid>(0),
		a
	);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_settled_selection_does_not_reopen_on_unrelated_promotion() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let key = b"settled.jpg".to_vec();
	let a = Uuid::new_v4();
	let b = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-settled')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	for (revision, site, utc) in [(a, db.context.site, 10i64), (b, db.secondary, 20)] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,logical_last_modified,clock) VALUES($1,$2,$3,$4,$1,'put',$5,clock_timestamp(),ROW($6::bigint,0::bigint,$5,$1)::action_clock)",&[&revision,&bucket,&key,&vec![0u8;32],&site,&utc]).await.unwrap();
	}
	heads::merge(&tx, db.context, bucket, &key, &[a, b]).await.unwrap();
	let resolution: Option<Uuid> = tx
		.query_one("SELECT selection_revision_id FROM object_head WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap()
		.get(0);
	assert!(resolution.is_some(), "selection must have durable resolution identity");
	// Two authenticated receipts, not a TTL, establish settlement.
	for site in [db.context.site, db.secondary] {
		p::resolution::acknowledge(&tx, db.context, resolution.unwrap(), site).await.unwrap();
	}
	tx.execute("UPDATE primary_assignment SET site_id=$1", &[&db.secondary]).await.unwrap();
	assert_eq!(heads::merge(&tx, db.context, bucket, &key, &[b, a]).await.unwrap(), a);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_foreign_writer_commit_captures_complete_native_projection() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let revision = Uuid::new_v4();
	let operation = Uuid::new_v4();
	let key = b"capture.jpg".to_vec();
	let source = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-capture-native')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost:10','https://localhost:10','own','test','path')",&[&source]).await.unwrap();
	tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,logical_last_modified,bytes_count,sha256,logical_etag,metadata,policy_context) VALUES($1,$2,$3,$4,$1,'put',$5,clock_timestamp(),1,$4,'\"test\"',$6,'{\"effectiveVersioning\":\"never_enabled\"}')",&[&revision,&bucket,&key,&vec![0u8;32],&db.secondary,&serde_json::json!({"content_type":null,"content_encoding":null,"content_disposition":null,"cache_control":null,"metadata":{}})]).await.unwrap();
	tx.execute("INSERT INTO operation(id,bucket_id,key_bytes,key_hash,origin_site,kind,request_digest,result_revision_id,state) VALUES($1,$2,$3,$4,$5,'put',$4,$6,'committed')",&[&operation,&bucket,&key,&vec![0u8;32],&db.secondary,&revision]).await.unwrap();
	tx.execute(
		"INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id) VALUES($1,$2,$3,'null')",
		&[&revision, &bucket, &key],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_etag,verified_size,verified_hash,state) VALUES($1,$2,$1,'\"native\"',1,$3,'verified')",&[&revision,&source,&vec![0u8;32]]).await.unwrap();
	tx.execute(
		"INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state) VALUES($1,$2,$3,$4,'live')",
		&[&bucket, &key, &vec![0u8; 32], &revision],
	)
	.await
	.unwrap();
	let context = p::journal::Context {
		site: db.secondary,
		..db.context
	};
	p::capture::object(&tx, context, revision, operation)
		.await
		.expect("a native commit on B must capture every fact atomically");
	tx.commit().await.unwrap();
}
