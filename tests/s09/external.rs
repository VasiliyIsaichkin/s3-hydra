use super::{data, reconcile, support::Fixture, versioned};
use uuid::Uuid;

async fn copied(f: &Fixture, bucket: Uuid, key: &str, deleted: bool) {
	tokio::time::timeout(std::time::Duration::from_secs(12),async {loop {
		let row=f.state.pool.get().await.unwrap().query_opt("SELECT h.state,(SELECT count(*) FROM replica_state p WHERE p.revision_id=h.head_revision_id AND p.state='verified') FROM object_head h WHERE h.bucket_id=$1 AND h.key_bytes=$2",&[&bucket,&key.as_bytes()]).await.unwrap();
		if let Some(row)=row && row.get::<_,String>(0)==if deleted{"deleted"}else{"live"} && row.get::<_,i64>(1)==2 {break;}
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	}}).await.expect("accepted external change must be durably reflected and copied");
}

#[tokio::test]
async fn t09_on_accepts_external_put_overwrite_and_delete_once() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let (aid, a) = &sources[0];
	let (bid, b) = &sources[1];
	let (aid, bid) = (*aid, *bid);
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	reconcile(&f, bucket, aid).await;
	reconcile(&f, bucket, bid).await;
	let key = format!("t09-external-{}", Uuid::new_v4());
	for (body, metadata) in [(b"first-external".as_slice(), "first"), (b"second-external-version".as_slice(), "second")] {
		a.client
			.put_object()
			.bucket(&a.descriptor.bucket)
			.key(&key)
			.body(body.to_vec().into())
			.content_type("image/jpeg")
			.metadata("source", metadata)
			.send()
			.await
			.unwrap();
		reconcile(&f, bucket, aid).await;
		let count = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
				&[&bucket, &key.as_bytes()],
			)
			.await
			.unwrap()
			.get::<_, i64>(0);
		assert_eq!(count, 1, "a confirmed external candidate must be adopted, not only listed");
		copied(&f, bucket, &key, false).await;
		let get = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
		assert_eq!(get.metadata().unwrap().get("source").map(String::as_str), Some(metadata));
		assert_eq!(get.body.collect().await.unwrap().into_bytes().as_ref(), body);
		let raw = b.client.get_object().bucket(&b.descriptor.bucket).key(&key).send().await.unwrap();
		assert_eq!(raw.metadata().unwrap().get("source").map(String::as_str), Some(metadata));
		assert_eq!(raw.body.collect().await.unwrap().into_bytes().as_ref(), body);
		reconcile(&f, bucket, bid).await;
	}
	a.client.delete_object().bucket(&a.descriptor.bucket).key(&key).send().await.unwrap();
	reconcile(&f, bucket, aid).await;
	copied(&f, bucket, &key, true).await;
	let count = f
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
		.get::<_, i64>(0);
	assert_eq!(count, 3, "rediscovery and repair materialization must not create additional logical operations");
	reconcile(&f, bucket, aid).await;
	let after = f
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
		.get::<_, i64>(0);
	assert_eq!(after, count);
	let response = b.client.head_object().bucket(&b.descriptor.bucket).key(&key).send().await;
	assert_eq!(response.unwrap_err().raw_response().unwrap().status().as_u16(), 404);
	versioned::cleanup(&sources).await;
	f.stop().await;
}
