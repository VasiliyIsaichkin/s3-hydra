use super::{
	data::{lb_client, own_key, source},
	support::Fixture,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_chains_obsolete_put_and_delete_jobs_do_not_override_the_latest_head() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = source(&f, bucket, 0).await;
	let (_, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	for deleted in [false, true] {
		let key = format!("t06-chain-{}", Uuid::new_v4());
		super::tcp("edge-B", false).await;
		let actions = if deleted {
			vec![Some(b"one".as_slice()), Some(b"two".as_slice()), None]
		} else {
			vec![Some(b"one".as_slice()), None, Some(b"three".as_slice())]
		};
		for action in actions {
			tokio::time::timeout(Duration::from_secs(10), async {
				loop {
					let result = match action {
						Some(bytes) => sdk
							.put_object()
							.bucket(bucket.to_string())
							.key(&key)
							.body(bytes.to_vec().into())
							.send()
							.await
							.map(|_| ())
							.map_err(|e| e.code().map(str::to_owned)),
						None => sdk
							.delete_object()
							.bucket(bucket.to_string())
							.key(&key)
							.send()
							.await
							.map(|_| ())
							.map_err(|e| e.code().map(str::to_owned)),
					};
					match result {
						Ok(()) => break,
						Err(Some(code)) if code == "OperationAborted" => tokio::time::sleep(Duration::from_millis(20)).await,
						error => panic!("unexpected mutation result: {error:?}"),
					}
				}
			})
			.await
			.expect("each admitted sequential mutation must finish");
		}
		super::tcp("edge-B", true).await;
		tokio::time::timeout(Duration::from_secs(12),async {loop {
			let complete:bool=f.state.pool.get().await.unwrap().query_one(
				"SELECT (SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified')=2 AND NOT EXISTS(SELECT 1 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND r.key_bytes=$2 AND j.state<>'complete')",&[&bucket,&key.as_bytes()]
			).await.unwrap().get(0);
			if complete {break;} tokio::time::sleep(Duration::from_millis(20)).await;
		}}).await.expect("current copies and superseded jobs must converge");
		for native in [&a, &b] {
			let object = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await;
			if deleted {
				assert_eq!(object.unwrap_err().code(), Some("NoSuchKey"));
			} else {
				assert_eq!(object.unwrap().body.collect().await.unwrap().into_bytes().as_ref(), b"three");
			}
			native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
		}
		let revisions: i64 = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM object_revision WHERE bucket_id=$1 AND key_bytes=$2",
				&[&bucket, &key.as_bytes()],
			)
			.await
			.unwrap()
			.get(0);
		assert_eq!(revisions, 3, "recovery must not invent another logical mutation");
	}
	f.stop().await;
}
