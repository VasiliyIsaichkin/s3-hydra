use super::{
	data::{lb_client, own_key, source},
	support::Fixture,
};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_resources_many_keys_keep_one_job_per_missing_copy_and_recover() {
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
	let objects: Vec<_> = (0..8).map(|_| format!("t06-resource-{}", Uuid::new_v4())).collect();
	for key in &objects {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.body(b"previous".to_vec().into())
			.send()
			.await
			.unwrap();
	}
	let db = f.state.pool.get().await.unwrap();
	tokio::time::timeout(Duration::from_secs(10), async {
		loop {
			let n: i64 = db
				.query_one(
					"SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND r.state='verified'",
					&[&bucket],
				)
				.await
				.unwrap()
				.get(0);
			if n == 16 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(25)).await;
		}
	})
	.await
	.unwrap();
	super::tcp("edge-B", false).await;
	let mut writes = Vec::new();
	for (n, key) in objects.iter().enumerate() {
		let client = sdk.clone();
		let key = key.clone();
		writes.push(tokio::spawn(async move {
			client
				.put_object()
				.bucket(bucket.to_string())
				.key(key)
				.body(vec![n as u8 + 1; 17 * 1048576].into())
				.send()
				.await
		}));
	}
	let outcomes = tokio::time::timeout(Duration::from_secs(40), futures_util::future::join_all(writes)).await;
	let obligations:i64=db.query_one("SELECT count(*) FROM repair_job j JOIN object_head h ON h.head_revision_id=j.revision_id WHERE h.bucket_id=$1 AND j.destination_source_id=$2 AND j.state<>'complete'",&[&bucket,&b_id]).await.unwrap().get(0);
	super::tcp("edge-B", true).await;
	assert!(
		outcomes.is_ok_and(|r| r.into_iter().all(|r| r.is_ok_and(|r| r.is_ok()))),
		"independent Keys must make progress within the configured credits"
	);
	assert_eq!(obligations, 8, "one durable obligation per missing destination, not a retry-amplified queue");
	tokio::time::timeout(Duration::from_secs(60), async {
		loop {
			let n: i64 = db
				.query_one(
					"SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND r.state='verified'",
					&[&bucket],
				)
				.await
				.unwrap()
				.get(0);
			if n == 16 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(25)).await;
		}
	})
	.await
	.expect("bounded repair workers must recover all eight objects");
	for (n, key) in objects.iter().enumerate() {
		for native in [&a, &b] {
			let got = native.client.get_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
			let got = got.body.collect().await.unwrap().into_bytes();
			assert_eq!(got.len(), 17 * 1048576);
			assert!(got.iter().all(|byte| *byte == n as u8 + 1), "no mixing between concurrent objects");
			native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
		}
	}
	drop(db);
	f.stop().await;
}
