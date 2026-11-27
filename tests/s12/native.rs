use super::support::Database;
use s3_hydra::replication::{heads, materialize};
use uuid::Uuid;

#[tokio::test]
async fn p12_late_native_fact_requeues_only_current_key_without_stealing_lease() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let key = b"late.jpg".to_vec();
	let [a, b, c] = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
	let sources = [Uuid::new_v4(), Uuid::new_v4()];
	let mut conn = db.pool.get().await.unwrap();
	let tx = conn.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-native')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	for (n, s) in sources.iter().enumerate() {
		tx.execute(
			"INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,$2,$2,'test','test','path')",
			&[s, &format!("https://localhost:{}", 100 + n)],
		)
		.await
		.unwrap();
		tx.execute(
			"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state,read_priority) VALUES($1,$2,$3,'active',$4)",
			&[&Uuid::new_v4(), &bucket, s, &(n as i32)],
		)
		.await
		.unwrap();
	}
	for (id, site, parents) in [(a, db.context.site, vec![]), (b, db.secondary, vec![]), (c, db.secondary, vec![a, b])] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,parent_revision_ids,bytes_count,sha256,logical_last_modified) VALUES($1,$2,$3,$4,$1,'put',$5,$6,1,$4,clock_timestamp())", &[&id,&bucket,&key,&vec![1u8;32],&site,&parents]).await.unwrap();
	}
	assert_eq!(heads::merge(&tx, db.context, bucket, &key, &[a, b]).await.unwrap(), a);
	tx.execute("UPDATE repair_job SET state='complete'", &[]).await.unwrap();
	materialize::late_publication(&tx, b, sources[0]).await.unwrap();
	let job = tx
		.query_one(
			"SELECT id,state,work_origin FROM repair_job WHERE revision_id=$1 AND destination_source_id=$2 AND kind='select_current'",
			&[&a, &sources[0]],
		)
		.await
		.unwrap();
	assert_eq!(job.get::<_, String>(1), "ready");
	assert_eq!(job.get::<_, String>(2), "peer_resolution");
	let id: Uuid = job.get(0);
	let owner = Uuid::new_v4();
	tx.execute(
		"UPDATE repair_job SET state='leased',lease_token=7,lease_owner=$2,lease_until=clock_timestamp()+interval '10 seconds' WHERE id=$1",
		&[&id, &owner],
	)
	.await
	.unwrap();
	materialize::late_publication(&tx, b, sources[0]).await.unwrap();
	let job = tx
		.query_one("SELECT state,lease_token,lease_owner FROM repair_job WHERE id=$1", &[&id])
		.await
		.unwrap();
	assert_eq!(job.get::<_, String>(0), "leased");
	assert_eq!(job.get::<_, i64>(1), 7);
	assert_eq!(job.get::<_, Uuid>(2), owner);
	assert!(
		tx.query_one("SELECT recheck_requested FROM repair_job WHERE id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, bool>(0),
		"a late publication during an owned request must survive its eventual completion"
	);
	let operation: Uuid = tx
		.query_one("SELECT operation_id FROM revision_execution WHERE revision_id=$1", &[&a])
		.await
		.unwrap()
		.get(0);
	let attempt = Uuid::new_v4();
	tx.execute("INSERT INTO mutation_attempt(id,operation_id,source_id,attempt,lease_token,expected_native_state,request_phase,verification_state,config_generation,credential_generation,worker_owner) VALUES($1,$2,$3,0,1,'{}','completed','verified',0,0,$4)",&[&attempt,&operation,&sources[0],&owner]).await.unwrap();
	s3_hydra::state::jobs::receipt(&tx, attempt, a, sources[0], "repair").await.unwrap();
	assert_eq!(
		tx.query_one("SELECT state FROM repair_job WHERE id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, String>(0),
		"leased",
		"another publication receipt cannot complete a selection claim"
	);
	tx.execute("UPDATE mutation_attempt SET repair_job_id=$2,repair_job_token=7 WHERE id=$1", &[&attempt, &id])
		.await
		.unwrap();
	s3_hydra::state::jobs::receipt(&tx, attempt, a, sources[0], "repair").await.unwrap();
	assert_eq!(
		tx.query_one("SELECT state FROM repair_job WHERE id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, String>(0),
		"ready",
		"the exact receipt retains a queued late-current check"
	);
	tx.execute(
		"UPDATE repair_job SET state='leased',lease_token=8,lease_owner=$2,lease_until=clock_timestamp()+interval '10 seconds',recheck_requested=false WHERE id=$1",
		&[&id, &owner],
	)
	.await
	.unwrap();
	s3_hydra::state::jobs::receipt(&tx, attempt, a, sources[0], "repair").await.unwrap();
	assert_eq!(
		tx.query_one("SELECT state FROM repair_job WHERE id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, String>(0),
		"leased",
		"a prior token cannot settle the next native check"
	);
	tx.execute("UPDATE mutation_attempt SET repair_job_token=8 WHERE id=$1", &[&attempt])
		.await
		.unwrap();
	s3_hydra::state::jobs::receipt(&tx, attempt, a, sources[0], "repair").await.unwrap();
	assert_eq!(
		tx.query_one("SELECT state FROM repair_job WHERE id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, String>(0),
		"complete"
	);
	for (n, s) in sources.iter().enumerate() {
		tx.execute(
			"INSERT INTO replica_state(revision_id,source_id,logical_version_id,state) VALUES($1,$2,$1,$3)",
			&[&a, s, &if n == 0 { "stale" } else { "indeterminate" }],
		)
		.await
		.unwrap();
	}
	materialize::availability(&tx, bucket, &key).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT state FROM object_head WHERE bucket_id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, String>(0),
		"live",
		"unknown is not proof of loss"
	);
	tx.execute("UPDATE replica_state SET state='missing' WHERE revision_id=$1", &[&a])
		.await
		.unwrap();
	materialize::availability(&tx, bucket, &key).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT state FROM object_head WHERE bucket_id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, String>(0),
		"payload_lost"
	);
	tx.execute(
		"UPDATE replica_state SET state='verified',verified_hash=$2,verified_size=1 WHERE revision_id=$1 AND source_id=$3",
		&[&a, &vec![1u8; 32], &sources[0]],
	)
	.await
	.unwrap();
	materialize::availability(&tx, bucket, &key).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT state FROM object_head WHERE bucket_id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, String>(0),
		"live"
	);
	assert_eq!(heads::merge(&tx, db.context, bucket, &key, &[c]).await.unwrap(), c);
	materialize::late_publication(&tx, b, sources[0]).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT count(*) FROM object_revision", &[]).await.unwrap().get::<_, i64>(0),
		3,
		"late work never fabricates a logical PUT"
	);
	tx.commit().await.unwrap();
}
