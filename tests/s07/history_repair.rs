use super::control::{control, tcp};
use super::{data, support::Fixture, versioned};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

pub(super) async fn hold_quiet(f: &Fixture, bucket: Uuid, destination: Uuid, key: &str) {
	let result = tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			let db = f.state.pool.get().await.unwrap();
			db.execute(
				"UPDATE repair_job SET state='blocked',blocked_reason='fixture_hold' WHERE destination_source_id=$1 AND state='ready'",
				&[&destination],
			)
			.await
			.unwrap();
			let quiet: bool = db
				.query_one(
					r#"SELECT NOT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id
		 WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND (m.request_phase IN ('publish_armed','publish_dispatched','native_completed')
		 OR (m.completion_authorized AND m.request_phase IN ('create_dispatched','staging'))))
		 AND NOT EXISTS(SELECT 1 FROM repair_job WHERE destination_source_id=$3 AND state NOT IN ('blocked','complete'))
		 AND NOT EXISTS(SELECT 1 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id
		 WHERE r.bucket_id=$1 AND r.key_bytes=$2 AND j.state IN ('ready','leased'))
		 AND NOT EXISTS(SELECT 1 FROM object_lease WHERE bucket_id=$1 AND key_bytes=$2 AND expires_at>clock_timestamp())"#,
					&[&bucket, &key.as_bytes(), &destination],
				)
				.await
				.unwrap()
				.get(0);
			if quiet {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await;
	if result.is_err() {
		let rows = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query(
				r#"SELECT o.state,m.request_phase,m.verification_state,
		 m.dispatch_token,m.lease_token,m.native_result->>'nativeVersion',m.native_result->>'error'
		 FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2 ORDER BY m.updated_at"#,
				&[&bucket, &key.as_bytes()],
			)
			.await
			.unwrap();
		let facts: Vec<_> = rows
			.iter()
			.map(|r| {
				(
					r.get::<_, String>(0),
					r.get::<_, String>(1),
					r.get::<_, String>(2),
					r.get::<_, i64>(3),
					r.get::<_, i64>(4),
					r.get::<_, Option<String>>(5),
					r.get::<_, Option<String>>(6),
				)
			})
			.collect();
		panic!("held jobs did not quiesce: {facts:?}");
	}
}

#[tokio::test]
async fn t07_version_repair_restores_each_history_payload_after_outage_and_restart() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "history-repair";
	tcp("edge-B", false).await;
	let mut versions = Vec::new();
	for body in [b"historical-first".as_slice(), b"current-second".as_slice()] {
		let result = sdk
			.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.body(body.to_vec().into())
			.send()
			.await
			.unwrap();
		versions.push(result.version_id.unwrap());
		hold_quiet(&f, bucket, sources[1].0, key).await;
	}
	for index in [0, 1] {
		assert_eq!(control("restart", json!({"index":index,"hard":true})).await, 200);
	}
	tcp("edge-B", true).await;
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE repair_job SET state='ready',blocked_reason=NULL,next_attempt_at=clock_timestamp() WHERE destination_source_id=$1 AND blocked_reason='fixture_hold'",
			&[&sources[1].0],
		)
		.await
		.unwrap();
	let repaired = tokio::time::timeout(Duration::from_secs(12), async {
		loop {
			let n: i64 = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					r#"SELECT count(*) FROM replica_state s JOIN object_revision r ON r.id=s.revision_id
		 WHERE r.bucket_id=$1 AND r.key_bytes=$2 AND r.kind='put' AND s.state='verified'"#,
					&[&bucket, &key.as_bytes()],
				)
				.await
				.unwrap()
				.get(0);
			if n == 4 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	let jobs: Vec<(String, Option<String>)> = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query(
			"SELECT j.state,j.blocked_reason FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 ORDER BY r.logical_order",
			&[&bucket],
		)
		.await
		.unwrap()
		.iter()
		.map(|r| (r.get(0), r.get(1)))
		.collect();
	if repaired {
		for (id, expected) in versions.iter().zip([b"historical-first".as_slice(), b"current-second".as_slice()]) {
			let logical = Uuid::parse_str(id).unwrap();
			let native: String = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT native_version_id FROM replica_state WHERE logical_version_id=$1 AND source_id=$2",
					&[&logical, &sources[1].0],
				)
				.await
				.unwrap()
				.get(0);
			let got = sources[1]
				.1
				.client
				.get_object()
				.bucket(&sources[1].1.descriptor.bucket)
				.key(key)
				.version_id(native)
				.send()
				.await
				.unwrap();
			assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), expected);
		}
		let current = sources[1]
			.1
			.client
			.get_object()
			.bucket(&sources[1].1.descriptor.bucket)
			.key(key)
			.send()
			.await
			.unwrap();
		assert_eq!(current.body.collect().await.unwrap().into_bytes().as_ref(), b"current-second");
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(repaired, "superseded head is still a required visible history version; jobs={jobs:?}");
}
