use super::cache;
use s3_hydra::replication::{self as p, PolicyBarrier};
use uuid::Uuid;
#[tokio::test]
async fn p13_historical_policy_barrier_keeps_retired_history_without_gating_a_new_roster_or_cancelling_current_work() {
	let (db, _, bucket, _, _) = cache::setup().await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let (sources, roster, desired) = p::policy_barrier::hashes(&tx, bucket).await.unwrap();
	let revision: Uuid = tx
		.query_one("SELECT policy_revision FROM virtual_bucket WHERE id=$1", &[&bucket])
		.await
		.unwrap()
		.get(0);
	let id = Uuid::new_v4();
	let mut v = PolicyBarrier {
		barrier_id: id.as_bytes().to_vec(),
		bucket_id: bucket.as_bytes().to_vec(),
		coordinator_site_id: db.secondary.as_bytes().to_vec(),
		policy_revision: revision.as_bytes().to_vec(),
		source_set_sha256: sources,
		roster_sha256: roster,
		desired_sha256: desired,
		phase: "prepare".into(),
		clock: Some(p::Clock {
			site_id: db.secondary.as_bytes().to_vec(),
			..Default::default()
		}),
		..Default::default()
	};
	tx.execute("UPDATE site SET deleted=true WHERE id=$1", &[&db.secondary]).await.unwrap();
	tx.execute("INSERT INTO site(id,name) VALUES($1,'policy-replacement')", &[&Uuid::new_v4()])
		.await
		.unwrap();
	assert!(p::policy_barrier::apply(&tx, db.context, &v).await.is_err());
	p::policy_barrier::apply_historical(&tx, db.context, &v)
		.await
		.expect("old verified control history must remain readable");
	assert_eq!(
		tx.query_one("SELECT count(*) FROM bucket_barrier_slot WHERE bucket_id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"old roster cannot gate the fresh site's traffic"
	);
	v.phase = "ready".into();
	p::policy_barrier::apply_historical(&tx, db.context, &v).await.unwrap();
	assert_ne!(
		tx.query_one("SELECT state FROM bucket_policy_barrier WHERE id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, String>(0),
		"applying"
	);
	v.phase = "release".into();
	p::policy_barrier::apply_historical(&tx, db.context, &v).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT state FROM bucket_policy_barrier WHERE id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, String>(0),
		"released"
	);
	let second = Uuid::new_v4();
	v.barrier_id = second.as_bytes().to_vec();
	v.phase = "prepare".into();
	p::policy_barrier::apply_historical(&tx, db.context, &v).await.unwrap();
	let current = Uuid::new_v4();
	tx.execute(
		"INSERT INTO source_operation(id,bucket_id,kind,state) VALUES($1,$2,'bucket_policy_apply','running')",
		&[&current, &bucket],
	)
	.await
	.unwrap();
	v.phase = "abort".into();
	v.safe_reason = "SourceSetChanged".into();
	p::policy_barrier::apply_historical(&tx, db.context, &v).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT state FROM source_operation WHERE id=$1", &[&current])
			.await
			.unwrap()
			.get::<_, String>(0),
		"running"
	);
	tx.rollback().await.unwrap();
}
