#![deny(unsafe_code)]

#[path = "s07/body_recovery.rs"]
mod body_recovery;

#[path = "s07/concurrency.rs"]
mod concurrency;
use support::lifecycle::fixture_control as control;
#[path = "s07/copy_scope.rs"]
mod copy_scope;
#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[path = "s07/delete_receipt.rs"]
mod delete_receipt;
#[path = "s07/final_controls.rs"]
mod final_controls;
#[path = "s07/history_repair.rs"]
mod history_repair;
#[path = "s07/inventory_history.rs"]
mod inventory_history;
#[path = "s07/late_owner.rs"]
mod late_owner;
#[path = "s07/late_unversioned.rs"]
mod late_unversioned;
#[path = "s07/listing.rs"]
mod listing;
#[path = "s07/markers.rs"]
mod markers;
#[path = "s07/mutation_controls.rs"]
mod mutation_controls;
#[path = "s07/null_deletes.rs"]
mod null_deletes;
#[path = "s07/null_versions.rs"]
mod null_versions;
#[path = "s07/reselection.rs"]
mod reselection;
#[path = "s07/review_null_repair.rs"]
mod review_null_repair;
#[path = "s07/review_races.rs"]
mod review_races;
#[path = "s07/review_selection.rs"]
mod review_selection;
#[path = "s07/seeded.rs"]
mod seeded;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
#[path = "s07/suspended_repair.rs"]
mod suspended_repair;
#[path = "s07/version_delete.rs"]
mod version_delete;
#[allow(dead_code)]
#[path = "shared/versioned.rs"]
mod versioned;
#[path = "s07/versions.rs"]
mod versions;

#[tokio::test]
async fn t07_version_put_returns_a_logical_id_distinct_from_native_ids() {
	let f = support::Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t07-{}", uuid::Uuid::new_v4());
	let result = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"first-version".to_vec().into())
		.send()
		.await
		.unwrap();
	let logical = result.version_id().map(str::to_owned);
	tokio::time::timeout(std::time::Duration::from_secs(8),async {loop {
		let n:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
		if n==2{break;}tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	}}).await.unwrap();
	let rows=f.state.pool.get().await.unwrap().query("SELECT r.logical_version_id,r.native_version_id FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 ORDER BY r.source_id",&[&bucket,&key.as_bytes()]).await.unwrap();
	let native: Vec<String> = rows.iter().map(|r| r.get::<_, Option<String>>(1).unwrap()).collect();
	let expected: uuid::Uuid = rows[0].get(0);
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_ne!(native[0], native[1], "fixture must provide genuinely distinct provider version identities");
	assert_eq!(
		logical,
		Some(expected.to_string()),
		"versioned PUT must return the stable logical version, not no version or a provider ID"
	);
	assert!(!native.contains(&expected.to_string()));
}
