use super::{data, reconcile, support::Fixture, versioned};
use uuid::Uuid;

#[tokio::test]
async fn t09_external_versions_keep_equal_payloads_markers_and_exact_deletions() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let (aid, a) = &sources[0];
	let (bid, b) = &sources[1];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	reconcile(&f, bucket, *aid).await;
	reconcile(&f, bucket, *bid).await;
	let key = format!("t09-external-versions-{}", Uuid::new_v4());
	let mut native_versions = Vec::new();
	for _ in 0..2 {
		let put = a
			.client
			.put_object()
			.bucket(&a.descriptor.bucket)
			.key(&key)
			.body(b"same-external-photo".to_vec().into())
			.content_type("image/jpeg")
			.send()
			.await
			.unwrap();
		native_versions.push(put.version_id().unwrap().to_owned());
	}
	reconcile(&f, bucket, *aid).await;
	let rows=f.state.pool.get().await.unwrap().query("SELECT v.wire_version_id,r.id FROM object_version v JOIN object_revision r ON r.id=v.revision_id WHERE v.bucket_id=$1 AND v.key_bytes=$2 AND v.removed_at IS NULL ORDER BY r.logical_order",&[&bucket,&key.as_bytes()]).await.unwrap();
	assert_eq!(rows.len(), 2, "two successful native versions stay distinct even with identical bytes");
	versioned::settled(&f, bucket).await;
	for row in &rows {
		let wire: String = row.get(0);
		let result = sdk.get_object().bucket(bucket.to_string()).key(&key).version_id(wire).send().await.unwrap();
		assert_eq!(result.body.collect().await.unwrap().into_bytes().as_ref(), b"same-external-photo");
	}
	reconcile(&f, bucket, *bid).await;
	let marker = a
		.client
		.delete_object()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.send()
		.await
		.unwrap()
		.version_id()
		.unwrap()
		.to_owned();
	reconcile(&f, bucket, *aid).await;
	versioned::settled(&f, bucket).await;
	assert_eq!(
		sdk.head_object()
			.bucket(bucket.to_string())
			.key(&key)
			.send()
			.await
			.unwrap_err()
			.raw_response()
			.unwrap()
			.status()
			.as_u16(),
		404
	);
	let target=f.state.pool.get().await.unwrap().query_one("SELECT r.id,p.native_version_id FROM native_version_alias a JOIN object_revision r ON r.id=a.revision_id JOIN replica_state p ON p.revision_id=r.id AND p.source_id=$4 WHERE r.bucket_id=$1 AND r.key_bytes=$2 AND a.source_id=$3 AND a.native_version_id=$5",&[&bucket,&key.as_bytes(),aid,bid,&native_versions[0]]).await.unwrap();
	let removed: Uuid = target.get(0);
	let destination: String = target.get(1);
	a.client
		.delete_object()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.version_id(&native_versions[0])
		.send()
		.await
		.unwrap();
	reconcile(&f, bucket, *aid).await;
	versioned::settled(&f, bucket).await;
	assert!(
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT removed_at IS NOT NULL FROM object_version WHERE revision_id=$1", &[&removed])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	assert_eq!(
		b.client
			.get_object()
			.bucket(&b.descriptor.bucket)
			.key(&key)
			.version_id(destination)
			.send()
			.await
			.unwrap_err()
			.raw_response()
			.unwrap()
			.status()
			.as_u16(),
		404
	);
	a.client
		.delete_object()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.version_id(marker)
		.send()
		.await
		.unwrap();
	reconcile(&f, bucket, *aid).await;
	versioned::settled(&f, bucket).await;
	let result = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	assert_eq!(result.body.collect().await.unwrap().into_bytes().as_ref(), b"same-external-photo");
	for source in [aid, bid] {
		reconcile(&f, bucket, *source).await;
	}
	let count: i64 = f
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
	assert_eq!(count, 5, "repair materializations and repeated scans create no additional logical versions");
	versioned::cleanup(&sources).await;
	f.stop().await;
}
