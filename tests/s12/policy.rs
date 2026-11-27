use super::support::Database;
use s3_hydra::replication::{self as p, policy_barrier};
use uuid::Uuid;

#[tokio::test]
async fn p12_policy_barrier_requires_every_site_and_closes_admission() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-barrier')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	let revision: Uuid = tx
		.query_one("SELECT policy_revision FROM virtual_bucket WHERE id=$1", &[&bucket])
		.await
		.unwrap()
		.get(0);
	let source = Uuid::new_v4();
	let payload = Uuid::new_v4();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost:90','https://localhost:90','own','test','path')", &[&source]).await.unwrap();
	tx.execute(
		"INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site) VALUES($1,$2,'known',$3,$1,'put',$4)",
		&[&payload, &bucket, &vec![0u8; 32], &db.context.site],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO replica_state(revision_id,source_id,logical_version_id,state) VALUES($1,$2,$1,'verified')",
		&[&payload, &source],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO repair_job(id,revision_id,destination_source_id,kind,work_origin) VALUES($1,$2,$3,'repair','peer_resolution')",
		&[&Uuid::new_v4(), &payload, &source],
	)
	.await
	.unwrap();
	assert!(
		!policy_barrier::busy(&tx, bucket).await.unwrap(),
		"an already verified, undispatched obligation cannot deadlock a policy barrier on the non-primary site"
	);
	let id = policy_barrier::begin(&tx, db.context, bucket, revision).await.unwrap();
	policy_barrier::ready(&tx, db.context, id).await.unwrap();
	assert!(!policy_barrier::can_apply(&tx, bucket, revision).await.unwrap());
	assert!(
		tx.query_one("SELECT EXISTS(SELECT 1 FROM bucket_barrier_slot WHERE bucket_id=$1)", &[&bucket])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	let remote = p::journal::Context {
		site: db.secondary,
		..db.context
	};
	policy_barrier::ready(&tx, remote, id).await.unwrap();
	assert!(policy_barrier::can_apply(&tx, bucket, revision).await.unwrap());
	assert!(
		policy_barrier::begin(&tx, db.context, bucket, Uuid::new_v4()).await.is_err(),
		"another desired policy cannot reuse an occupied slot"
	);
}

#[tokio::test]
async fn p12_policy_superseded_ready_never_authorizes_old_apply() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-policy-old')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	let revision: Uuid = tx
		.query_one("SELECT policy_revision FROM virtual_bucket WHERE id=$1", &[&bucket])
		.await
		.unwrap()
		.get(0);
	let barrier = policy_barrier::begin(&tx, db.context, bucket, revision).await.unwrap();
	let newer = Uuid::new_v4();
	tx.execute("UPDATE virtual_bucket SET policy_revision=$2 WHERE id=$1", &[&bucket, &newer])
		.await
		.unwrap();
	let other = p::journal::Context {
		site: db.secondary,
		..db.context
	};
	policy_barrier::ready(&tx, other, barrier).await.unwrap();
	assert!(!policy_barrier::can_apply(&tx, bucket, revision).await.unwrap());
	assert_eq!(
		tx.query_one(
			"SELECT state||':'||reason FROM bucket_barrier_ready WHERE barrier_id=$1 AND site_id=$2",
			&[&barrier, &db.secondary]
		)
		.await
		.unwrap()
		.get::<_, String>(0),
		"busy:PolicyChanged"
	);
	tx.commit().await.unwrap();
	policy_barrier::pending(&db.pool, db.context).await.unwrap();
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT state FROM bucket_policy_barrier WHERE id=$1", &[&barrier])
			.await
			.unwrap()
			.get::<_, String>(0),
		"aborted"
	);
}
