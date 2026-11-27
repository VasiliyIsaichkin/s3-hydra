use super::{control::tcp, data, history_repair::hold_quiet, support::Fixture, versioned};
use s3_hydra::sources::Native;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t07_review_head_deletion_moves_selection_when_target_never_reached_destination() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "delete-unmapped-selection";
	for value in [b"v1", b"v2"] {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.body(value.to_vec().into())
			.send()
			.await
			.unwrap();
		versioned::settled(&f, bucket).await;
	}
	tcp("edge-B", false).await;
	let third = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"v3".to_vec().into())
		.send()
		.await
		.unwrap();
	hold_quiet(&f, bucket, sources[1].0, key).await;
	tcp("edge-B", true).await;
	data::restore_source_after_fault(&f, sources[1].0).await;
	let db = f.state.pool.get().await.unwrap();
	let missing: bool = db
		.query_one(
			"SELECT native_version_id IS NULL FROM replica_state s JOIN object_head h ON h.head_revision_id=s.revision_id WHERE h.bucket_id=$1 AND s.source_id=$2",
			&[&bucket, &sources[1].0],
		)
		.await
		.unwrap()
		.get(0);
	assert!(missing, "V3 must never have reached B");
	let first: Uuid = db
		.query_one(
			"SELECT id FROM object_revision WHERE bucket_id=$1 AND key_bytes=$2 AND kind='put' ORDER BY logical_order LIMIT 1",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap()
		.get(0);
	drop(db);
	// Model a late historical native publication and its durable selection obligation.
	// Holding only that obligation makes the receipt/head-change schedule deterministic.
	let late = sources[1]
		.1
		.client
		.put_object()
		.bucket(&sources[1].1.descriptor.bucket)
		.key(key)
		.body(b"v1".to_vec().into())
		.send()
		.await
		.unwrap();
	let mut db = f.state.pool.get().await.unwrap();
	let tx = db.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO native_version_alias(id,revision_id,source_id,native_version_id,native_etag) VALUES($1,$2,$3,$4,$5)",
		&[&Uuid::new_v4(), &first, &sources[1].0, &late.version_id(), &late.e_tag()],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO repair_job(id,revision_id,destination_source_id,kind) SELECT $1,head_revision_id,$2,'select_current' FROM object_head WHERE bucket_id=$3 AND key_bytes=$4",
		&[&Uuid::new_v4(),&sources[1].0,&bucket,&key.as_bytes()]).await.unwrap();
	tx.execute(
		"UPDATE repair_job SET state='blocked',blocked_reason='fixture_hold' WHERE destination_source_id=$1 AND kind='select_current' AND state='ready'",
		&[&sources[1].0],
	)
	.await
	.unwrap();
	tx.commit().await.unwrap();
	drop(db);
	sdk.delete_object()
		.bucket(bucket.to_string())
		.key(key)
		.version_id(third.version_id().unwrap())
		.send()
		.await
		.unwrap();
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE repair_job SET state='ready',blocked_reason=NULL,next_attempt_at=clock_timestamp() WHERE destination_source_id=$1 AND blocked_reason='fixture_hold'",
			&[&sources[1].0],
		)
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let raw = sources[1]
		.1
		.client
		.get_object()
		.bucket(&sources[1].1.descriptor.bucket)
		.key(key)
		.send()
		.await
		.unwrap()
		.body
		.collect()
		.await
		.unwrap()
		.into_bytes();
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(
		raw.as_ref(),
		b"v2",
		"head changes must move existing selection obligations even without a deleted-target mapping"
	);
}

#[tokio::test]
async fn t07_review_exact_delete_reselects_the_logical_predecessor_after_reordered_materializations() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "delete-reordered-current";
	tcp("edge-B", false).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"v1".to_vec().into())
		.send()
		.await
		.unwrap();
	hold_quiet(&f, bucket, sources[1].0, key).await;
	tcp("edge-B", true).await;
	data::restore_source_after_fault(&f, sources[1].0).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"v2".to_vec().into())
		.send()
		.await
		.unwrap();
	super::versions::current_copies(&f, bucket, key).await;
	let third = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"v3".to_vec().into())
		.send()
		.await
		.unwrap();
	super::versions::current_copies(&f, bucket, key).await;
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE repair_job SET state='ready',blocked_reason=NULL,next_attempt_at=clock_timestamp() WHERE destination_source_id=$1 AND blocked_reason='fixture_hold'",
			&[&sources[1].0],
		)
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	sdk.delete_object()
		.bucket(bucket.to_string())
		.key(key)
		.version_id(third.version_id().unwrap())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let mut selected = true;
	for (_, source) in &sources {
		selected &= source
			.client
			.get_object()
			.bucket(&source.descriptor.bucket)
			.key(key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
			.as_ref() == b"v2";
	}
	let a_versions = sources[0]
		.1
		.client
		.list_object_versions()
		.bucket(&sources[0].1.descriptor.bucket)
		.prefix(key)
		.send()
		.await
		.unwrap()
		.versions()
		.len();
	let logical = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(key)
		.send()
		.await
		.unwrap()
		.body
		.collect()
		.await
		.unwrap()
		.into_bytes();
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(logical.as_ref(), b"v2");
	assert!(
		selected,
		"raw current must agree with the selected logical predecessor, regardless of materialization order"
	);
	assert_eq!(
		a_versions, 2,
		"an already selected immutable native copy must not be rewritten merely to confirm selection"
	);
}

#[tokio::test]
async fn t07_review_exact_delete_current_only_import_hides_but_preserves_legacy_history() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "current-only-deletion";
	let mut originals = Vec::new();
	for value in [b"v1", b"v2", b"v3"] {
		originals.push(
			sources[0]
				.1
				.client
				.put_object()
				.bucket(&sources[0].1.descriptor.bucket)
				.key(key)
				.body(value.to_vec().into())
				.send()
				.await
				.unwrap()
				.version_id
				.unwrap(),
		);
	}
	reindex(&f, bucket, &sources).await;
	let versions = sdk.list_object_versions().bucket(bucket.to_string()).send().await.unwrap();
	assert_eq!(versions.versions().len(), 1);
	versioned::settled(&f, bucket).await;
	sdk.delete_object()
		.bucket(bucket.to_string())
		.key(key)
		.version_id(versions.versions()[0].version_id().unwrap())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let mut hidden = true;
	for (_, source) in &sources {
		hidden &= source
			.client
			.head_object()
			.bucket(&source.descriptor.bucket)
			.key(key)
			.send()
			.await
			.err()
			.is_some_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404));
	}
	let native = sources[0]
		.1
		.client
		.list_object_versions()
		.bucket(&sources[0].1.descriptor.bucket)
		.prefix(key)
		.send()
		.await
		.unwrap();
	let retained = originals[..2]
		.iter()
		.all(|id| native.versions().iter().any(|v| v.version_id() == Some(id.as_str())));
	let listed = sdk.list_object_versions().bucket(bucket.to_string()).send().await.unwrap();
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(
		hidden,
		"deleting the only logical version must not expose an unimported legacy payload as raw current"
	);
	assert!(retained, "native history outside current-only import must be preserved");
	assert!(
		listed.versions().is_empty() && listed.delete_markers().is_empty(),
		"native selection must not invent a logical version"
	);
}

async fn reindex(f: &Fixture, bucket: Uuid, sources: &[(Uuid, Native); 2]) {
	let mut db = f.state.pool.get().await.unwrap();
	let tx = db.transaction().await.unwrap();
	tx.execute("UPDATE bucket_policy SET import_existing_versions=false WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap();
	tx.execute("UPDATE virtual_bucket SET inventory_complete=false,state='pending' WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"DELETE FROM inventory_job WHERE binding_id IN (SELECT id FROM bucket_source WHERE bucket_id=$1)",
		&[&bucket],
	)
	.await
	.unwrap();
	for (source, _) in sources {
		tx.execute(
			"UPDATE bucket_source SET applied_state='initializing' WHERE bucket_id=$1 AND source_id=$2",
			&[&bucket, source],
		)
		.await
		.unwrap();
		tx.execute(
			"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_attach','running')",
			&[&Uuid::new_v4(), source, &bucket],
		)
		.await
		.unwrap();
	}
	tx.commit().await.unwrap();
	drop(db);
	tokio::time::timeout(Duration::from_secs(20), async {
		loop {
			let done: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT inventory_complete FROM virtual_bucket WHERE id=$1", &[&bucket])
				.await
				.unwrap()
				.get(0);
			if done {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
}
