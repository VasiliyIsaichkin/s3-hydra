use super::support::Database;
use s3_hydra::replication::{self as p, binding_compatibility};
use uuid::Uuid;

#[tokio::test]
async fn p12_merged_first_use_blocks_incompatible_binding_without_downgrade() {
	let db = Database::fresh(true).await;
	let (bucket, source, binding) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-admission')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'time_order','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost:10','https://localhost:10','test','test','path')", &[&source]).await.unwrap();
	tx.execute(
		"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state,read_priority) VALUES($1,$2,$3,'active',0)",
		&[&binding, &bucket, &source],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,'form','PutObject',ARRAY['positive','negative'],'first_use',1)", &[&bucket]).await.unwrap();
	for (n, state) in [(1, "supported"), (2, "unsupported"), (3, "forbidden"), (4, "unknown"), (5, "supported")] {
		let evidence = if n == 1 { "positive" } else { "negative" };
		let clock = p::Clock {
			utc_ms: n as i64,
			site_id: db.secondary.as_bytes().to_vec(),
			action_id: Uuid::new_v4().as_bytes().to_vec(),
			..Default::default()
		};
		p::projections::apply(
			&tx,
			db.context,
			&p::EventPayload {
				record: Some(p::event_payload::Record::CapabilityEvidence(p::CapabilityEvidence {
					source_id: source.as_bytes().to_vec(),
					fact_revision: n,
					feature: "form".into(),
					operation: "PutObject".into(),
					state: state.into(),
					evidence_level: evidence.into(),
					limits_json: b"{}".to_vec(),
					clock: Some(clock),
					..Default::default()
				})),
			},
			n as i64,
			Uuid::new_v4(),
		)
		.await
		.unwrap();
		let row = tx
			.query_one("SELECT compatibility_blocked,applied_state FROM bucket_source WHERE id=$1", &[&binding])
			.await
			.unwrap();
		assert_eq!(row.get::<_, bool>(0), n != 5);
		assert_eq!(row.get::<_, String>(1), if n == 5 { "active" } else { "blocked" });
	}
	binding_compatibility::bucket(&tx, bucket).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT cardinality(required_evidence) FROM required_capability WHERE bucket_id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, i32>(0),
		2
	);
	assert_eq!(
		tx.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get::<_, i64>(0),
		0,
		"re-admission is derived state without echo"
	);
	tx.commit().await.unwrap();
}
