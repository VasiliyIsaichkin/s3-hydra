use super::support::*;
use s3_hydra::state::{operations, outbox, types::*};
use uuid::Uuid;

#[tokio::test]
async fn restart_keeps_old_pending_tombstones_and_unresolved_attempts() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let req = request(b, "pending");
	let lease = operations::prepare(&p.foreground, &req, 60000).await.unwrap();
	operations::mark_indeterminate(&p.foreground, &lease).await.unwrap();
	let source = source(&p.foreground).await;
	p.foreground.get().await.unwrap().execute("INSERT INTO mutation_attempt(id,operation_id,source_id,attempt,lease_token,expected_native_state,request_phase,verification_state) VALUES($1,$2,$3,1,$4,'{}','dispatched','unresolved')", &[&Uuid::new_v4(),&req.id,&source,&lease.token]).await.unwrap();
	let mut delete = request(b, "deleted");
	delete.kind = OperationKind::Delete;
	let lease = operations::prepare(&p.foreground, &delete, 60000).await.unwrap();
	let d = decision();
	operations::commit_metadata(&p.foreground, &lease, &d).await.unwrap();
	let client = p.foreground.get().await.unwrap();
	client
		.execute(
			"UPDATE operation SET created_at=now()-interval '365 days',updated_at=now()-interval '365 days' WHERE bucket_id=$1",
			&[&b],
		)
		.await
		.unwrap();
	client
		.execute("UPDATE delete_record SET created_at=now()-interval '365 days' WHERE bucket_id=$1", &[&b])
		.await
		.unwrap();
	drop(client);
	drop(p);
	let restarted = pools();
	assert_eq!(
		operations::lookup(&restarted.foreground, req.id, &req.request_digest).await.unwrap(),
		Some(DurableOutcome::Indeterminate)
	);
	outbox::publish(&restarted.background, 256).await.unwrap();
	let client = restarted.management.get().await.unwrap();
	assert_eq!(
		client
			.query_one("SELECT count(*) FROM delete_record WHERE bucket_id=$1", &[&b])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	assert_eq!(
		client
			.query_one("SELECT count(*) FROM mutation_attempt WHERE operation_id=$1", &[&req.id])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	assert_eq!(
		client
			.query_one("SELECT count(*) FROM operation WHERE bucket_id=$1", &[&b])
			.await
			.unwrap()
			.get::<_, i64>(0),
		2
	);
	assert!(operations::lookup(&restarted.foreground, Uuid::new_v4(), &[42; 32]).await.unwrap().is_none());
}
