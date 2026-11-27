use super::{
	control,
	data::{lb_client, own_key, source},
	support::Fixture,
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_fault_complete_denial_requires_new_complete_evidence_not_just_basic_io() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (b_id, b) = source(&f, bucket, 1).await;
	for (id, native) in [(a_id, &a), (b_id, &b)] {
		let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), id, 0, 0).await.unwrap();
		let mut probe = s3_hydra::sources::probe::Probe {
			native,
			journal: &journal,
			evidence: Vec::new(),
		};
		let checked = probe.multipart("unused").await;
		let clean = probe.cleanup().await;
		checked.unwrap();
		clean.unwrap();
	}
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-complete-permissions-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"previous".to_vec().into())
		.send()
		.await
		.unwrap();
	let db = f.state.pool.get().await.unwrap();
	tokio::time::timeout(Duration::from_secs(8),async {loop {
		let n:i64=db.query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
		if n==2 {break;} tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	super::tcp("edge-A", false).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(vec![61u8; 9 * 1048576].into())
		.send()
		.await
		.unwrap();
	db.execute(
		"UPDATE repair_job SET state='blocked',blocked_reason='fixture_hold' WHERE destination_source_id=$1 AND state<>'complete'",
		&[&a_id],
	)
	.await
	.unwrap();
	tokio::time::timeout(Duration::from_secs(6),async {loop {
		let done:bool=db.query_one("SELECT NOT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3 AND (m.completion_authorized OR m.request_phase IN ('publish_dispatched','create_dispatched')))",&[&bucket,&key.as_bytes(),&a_id]).await.unwrap().get(0);
		if done {break;}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	super::tcp("edge-A", true).await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":403,"method":"POST","queryKey":"uploadId","path":format!("/{}/{key}",a.descriptor.bucket)}})
		)
		.await,
		200
	);
	db.execute(
		"UPDATE repair_job SET state='ready',blocked_reason=NULL,next_attempt_at=clock_timestamp() WHERE destination_source_id=$1 AND state<>'complete'",
		&[&a_id],
	)
	.await
	.unwrap();
	let blocked = tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			let yes: bool = db
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM repair_job WHERE destination_source_id=$1 AND state='blocked' AND blocked_reason='permissions')",
					&[&a_id],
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
	if blocked {
		let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), a_id, 0, 0).await.unwrap();
		let mut probe = s3_hydra::sources::probe::Probe {
			native: &a,
			journal: &journal,
			evidence: Vec::new(),
		};
		let check = probe.key().await.unwrap();
		probe.put(&check, b"basic-only".to_vec(), None, false).await.unwrap();
		assert_eq!(probe.get(&check, None).await.unwrap().0, b"basic-only");
		assert_eq!(
			a.client
				.head_object()
				.bucket(&a.descriptor.bucket)
				.key(&check)
				.send()
				.await
				.unwrap()
				.content_length(),
			Some(10)
		);
		probe
			.record(
				"PutGetHead",
				"basic",
				"supported",
				"functional_positive",
				"Actual PUT/GET/HEAD; no new MPU evidence yet",
			)
			.await
			.unwrap();
		tokio::time::timeout(Duration::from_millis(700), async {
			loop {
				let yes: bool = db
					.query_one(
						"SELECT EXISTS(SELECT 1 FROM repair_job WHERE destination_source_id=$1 AND state='blocked' AND blocked_reason='permissions')",
						&[&a_id],
					)
					.await
					.unwrap()
					.get(0);
				assert!(yes, "basic IO cannot establish permission for CompleteMultipartUpload");
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.unwrap_err();
		let checked = probe.multipart("unused").await;
		let clean = probe.cleanup().await;
		checked.unwrap();
		clean.unwrap();
		tokio::time::timeout(Duration::from_secs(15), async {
			loop {
				let yes: bool = db
					.query_one(
						"SELECT NOT EXISTS(SELECT 1 FROM repair_job WHERE destination_source_id=$1 AND state<>'complete')",
						&[&a_id],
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
		.unwrap();
		let got = a.client.get_object().bucket(&a.descriptor.bucket).key(&key).send().await.unwrap();
		assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), vec![61u8; 9 * 1048576]);
	}
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	drop(db);
	f.stop().await;
	assert!(blocked, "a rejected Complete must block that repair form instead of blind retries");
}
