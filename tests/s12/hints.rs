use super::support::Database;
use s3_hydra::state::{
	operations,
	types::{DurableOutcome, ObjectKey, OperationKind, Prepare},
};
use uuid::Uuid;

#[tokio::test]
async fn p12_known_hint_blocks_new_writer_but_not_started_work() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let c = db.pool.get().await.unwrap();
	c.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-hints')", &[&bucket])
		.await
		.unwrap();
	c.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode,effective_versioning) VALUES($1,'primary_site','off','never_enabled')",
		&[&bucket],
	)
	.await
	.unwrap();
	let request = Prepare {
		id: Uuid::new_v4(),
		bucket,
		key: ObjectKey::new(b"photo.jpg".to_vec()).unwrap(),
		site: db.context.site,
		owner: Uuid::new_v4(),
		kind: OperationKind::Put,
		request_digest: [1; 32],
		expected_parents: vec![],
	};
	c.execute("INSERT INTO peer_inflight(producer_site,operation_id,bucket_id,key_bytes,generation,expires_at) VALUES($1,$2,$3,$4,1,clock_timestamp()+interval '15 seconds')", &[&db.secondary,&Uuid::new_v4(),&bucket,&request.key.bytes()]).await.unwrap();
	assert!(operations::prepare(&db.pool, &request, 10000).await.is_err());
	assert_eq!(
		c.query_one("SELECT count(*) FROM operation", &[]).await.unwrap().get::<_, i64>(0),
		0,
		"known conflict is rejected before native intent"
	);
	c.execute("UPDATE peer_inflight SET expires_at=clock_timestamp()-interval '1 second'", &[])
		.await
		.unwrap();
	operations::prepare(&db.pool, &request, 10000).await.unwrap();
	c.execute("UPDATE peer_inflight SET expires_at=clock_timestamp()+interval '15 seconds',generation=2", &[])
		.await
		.unwrap();
	assert_eq!(
		operations::lookup(&db.pool, request.id, &request.request_digest).await.unwrap(),
		Some(DurableOutcome::Prepared),
		"late hint never cancels an already accepted local operation"
	);
}
