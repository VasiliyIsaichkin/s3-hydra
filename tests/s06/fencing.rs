use super::{data::source, support::Fixture};
use s3_hydra::{
	objects::{ObjectService, state},
	state::database::Pools,
};
use uuid::Uuid;

#[tokio::test]
async fn t06_fencing_old_worker_cannot_rearm_attempt_after_pg_handoff() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	source(&fixture, bucket, 0).await;
	let pools = Pools::new(&fixture.config.config.database, fixture.config.postgres_dsn.as_ref().unwrap()).unwrap();
	let service = ObjectService::new(fixture.state.clone(), pools, &fixture.config.config);
	let key = format!("t06-{}", Uuid::new_v4());
	let lease = state::prepare(&service, bucket, &key, [0; 32]).await.unwrap();
	let native = service.registry.sources(&service, bucket).await.unwrap().remove(0);
	let attempt = state::attempt(&service, &lease, &native).await.unwrap();
	let mut db = fixture.state.pool.get().await.unwrap();
	let tx = db.transaction().await.unwrap();
	let new_owner = Uuid::new_v4();
	let next = lease.token + 1;
	tx.execute(
		"UPDATE object_lease SET owner_instance=$2,token=$3,expires_at=clock_timestamp()+interval '60 seconds' WHERE operation_id=$1",
		&[&lease.operation, &new_owner, &next],
	)
	.await
	.unwrap();
	tx.execute("UPDATE mutation_attempt SET lease_token=$2 WHERE id=$1", &[&attempt, &next])
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(db);

	let result = state::phase(&service, attempt, "publish_dispatched", None).await;
	let phase: String = fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT request_phase FROM mutation_attempt WHERE id=$1", &[&attempt])
		.await
		.unwrap()
		.get(0);
	fixture.stop().await;

	assert!(
		result.is_err() && phase == "prepared",
		"an old service instance must not borrow the replacement owner's mutable lease token"
	);
}
