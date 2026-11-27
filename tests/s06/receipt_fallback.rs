use super::{
	control,
	data::{lb_client, own_key, source},
	support::Fixture,
};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

async fn seed_ready(f: &Fixture, bucket: Uuid, key: &str) -> bool {
	f.state.pool.get().await.unwrap().query_one(
		"SELECT count(*)=2 AND NOT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND (m.request_phase IN ('publish_armed','publish_dispatched','native_completed') OR (m.completion_authorized AND m.request_phase IN ('create_dispatched','staging')))) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]
	).await.unwrap().get(0)
}

#[tokio::test]
async fn t06_receipt_setup_waits_for_pending_seed_transport() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = source(&f, bucket, 0).await;
	let (b_id, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let key = format!("t06-seed-{}", Uuid::new_v4());
	lb_client(&f, &keys, bucket)
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"previous".to_vec().into())
		.send()
		.await
		.unwrap();
	super::versioned::settled(&f, bucket).await;
	for native in [&a, &b] {
		assert_eq!(
			native
				.client
				.get_object()
				.bucket(&native.descriptor.bucket)
				.key(&key)
				.send()
				.await
				.unwrap()
				.body
				.collect()
				.await
				.unwrap()
				.into_bytes()
				.as_ref(),
			b"previous"
		);
	}
	super::support::lifecycle::control("stop").await;
	assert!(seed_ready(&f, bucket, &key).await);
	let db = f.owner.get().await.unwrap();
	let attempt: Uuid = db.query_one("SELECT m.id FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id JOIN object_head h ON h.head_revision_id=o.result_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND m.source_id=$3 AND m.request_phase='completed' ORDER BY m.updated_at LIMIT 1",&[&bucket,&key.as_bytes(),&b_id]).await.unwrap().get(0);
	// Explicit model: bytes and both verified replicas remain intact, while a
	// native transport has not yet reached its terminal PG record. No replay.
	db.execute("UPDATE mutation_attempt SET request_phase='native_completed' WHERE id=$1", &[&attempt])
		.await
		.unwrap();
	assert!(
		!seed_ready(&f, bucket, &key).await,
		"two verified replicas are insufficient while an earlier publish remains pending"
	);
	db.execute("UPDATE mutation_attempt SET request_phase='completed' WHERE id=$1", &[&attempt])
		.await
		.unwrap();
	assert!(seed_ready(&f, bucket, &key).await);
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
}

async fn save_precondition(f: &Fixture, bucket: Uuid, key: &str, barrier_status: u16, client: &str) {
	let db = f.owner.get().await.unwrap();
	let row = db.query_one(
		"SELECT COALESCE(jsonb_agg(jsonb_build_object('operation',o.id,'state',o.state,'phase',m.request_phase,'verification',m.verification_state,'source',m.source_id,'authorized',m.completion_authorized)),'[]') FROM operation o LEFT JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2",&[&bucket,&key.as_bytes()]
	).await.unwrap();
	let locks = db.query_one("SELECT COALESCE(jsonb_agg(jsonb_build_object('pid',pid,'wait',wait_event,'blocking',pg_blocking_pids(pid))),'[]') FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'",&[]).await.unwrap();
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let run = Uuid::parse_str(manifest["runId"].as_str().unwrap()).unwrap();
	let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
		.join(".local/results")
		.join(run.to_string())
		.join("p06-receipt-precondition.json");
	std::fs::write(
		path,
		serde_json::to_vec_pretty(
			&json!({"stage":"before_source_failure","barrierStatus":barrier_status,"client":client,"operations":row.get::<_,Value>(0),"locks":locks.get::<_,Value>(0),"lockVisibility":"migration role may hide runtime wait fields"}),
		)
		.unwrap(),
	)
	.unwrap();
}

#[tokio::test]
async fn t06_recovery_unreachable_first_receipt_does_not_starve_a_surviving_copy() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (_, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-receipt-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"previous".to_vec().into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			if seed_ready(&f, bucket, &key).await {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	let mut db = f.state.pool.get().await.unwrap();
	let tx = db.transaction().await.unwrap();
	tx.query_one(
		"SELECT head_revision_id FROM object_head WHERE bucket_id=$1 AND key_bytes=$2 FOR UPDATE",
		&[&bucket, &key.as_bytes()],
	)
	.await
	.unwrap();
	let barrier = format!("receipt-{key}");
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"barrier","barrier":barrier,"method":"PUT","path":format!("/{}/{key}",b.descriptor.bucket)}})
		)
		.await,
		200
	);
	let client = sdk.clone();
	let target = key.clone();
	let writing = tokio::spawn(async move {
		client
			.put_object()
			.bucket(bucket.to_string())
			.key(target)
			.body(b"surviving-new".to_vec().into())
			.send()
			.await
	});
	let reached = control("barrier/wait", json!({"route":"B","barrier":barrier})).await;
	if reached != 200 {
		use aws_sdk_s3::error::ProvideErrorMetadata as _;
		let outcome = if writing.is_finished() {
			match writing.await.unwrap() {
				Ok(_) => "unexpected_success",
				Err(error) => match error.as_service_error().and_then(|e| e.code()) {
					Some("OperationAborted") => "OperationAborted",
					Some("SlowDown") => "SlowDown",
					Some("ServiceUnavailable") => "ServiceUnavailable",
					_ => "other_error",
				},
			}
		} else {
			"still_waiting"
		};
		save_precondition(&f, bucket, &key, reached, outcome).await;
		panic!("replacement barrier not reached: {reached}; see p06-receipt-precondition.json");
	}
	tokio::time::timeout(Duration::from_secs(8),async {loop {
		let done:bool=f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND o.state='prepared' AND m.source_id=$3 AND m.request_phase='native_completed')",&[&bucket,&key.as_bytes(),&a_id]).await.unwrap().get(0);
		if done {break;}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	assert_eq!(control("barrier/release", json!({"route":"B","barrier":barrier})).await, 200);
	let operation=tokio::time::timeout(Duration::from_secs(8),async {loop {
		let rows=f.state.pool.get().await.unwrap().query("SELECT o.id,m.source_id FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND o.state='prepared' AND m.request_phase='native_completed' ORDER BY m.updated_at,m.id",&[&bucket,&key.as_bytes()]).await.unwrap();
		if rows.len()==2 {assert_eq!(rows[0].get::<_,Uuid>(1),a_id);break rows[0].get::<_,Uuid>(0);}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	assert!(!writing.is_finished(), "no ACK before the catalog transaction");
	for index in [0, 1] {
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	}
	super::tcp("edge-A", false).await;
	tx.commit().await.unwrap();
	drop(db);
	assert!(writing.await.unwrap().is_err());
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id=$1",
			&[&operation],
		)
		.await
		.unwrap();
	for index in [0, 1] {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	let recovered = tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			let yes: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT result_revision_id IS NOT NULL AND state IN ('committed','replicating','converged') FROM operation WHERE id=$1",
					&[&operation],
				)
				.await
				.unwrap()
				.get(0);
			if yes {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	if recovered {
		let got = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
		assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), b"surviving-new");
	}
	super::tcp("edge-A", true).await;
	assert_eq!(control("fault/clear", json!({"route":"B"})).await, 200);
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
	assert!(recovered, "unreachable A must not monopolize recovery while B has a durable complete receipt");
}
