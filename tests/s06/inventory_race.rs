use super::{
	control,
	data::{lb_client, own_key, source},
	support::Fixture,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_union_old_initial_inventory_does_not_replace_foreground_put_or_resurrect_delete() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = source(&f, bucket, 0).await;
	let (b_id, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let prefix = format!("000-{}", Uuid::new_v4());
	let put_key = format!("{prefix}-put");
	let delete_key = format!("{prefix}-delete");
	for key in [&put_key, &delete_key] {
		b.client
			.put_object()
			.bucket(&b.descriptor.bucket)
			.key(key)
			.body(b"old-native-snapshot".to_vec().into())
			.send()
			.await
			.unwrap();
	}
	let barrier = format!("inventory-{prefix}");
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"barrier","barrier":barrier,"method":"GET","queryKey":"list-type"}})
		)
		.await,
		200
	);
	let db = f.state.pool.get().await.unwrap();
	db.execute(
		"UPDATE bucket_source SET applied_state='initializing',observe_external=false WHERE source_id=$1",
		&[&b_id],
	)
	.await
	.unwrap();
	db.execute("UPDATE virtual_bucket SET inventory_complete=false WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	db.execute(
		"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_attach','running')",
		&[&Uuid::new_v4(), &b_id, &bucket],
	)
	.await
	.unwrap();
	assert_eq!(control("barrier/wait", json!({"route":"B","barrier":barrier})).await, 200);
	let put = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&put_key)
		.body(b"foreground-new".to_vec().into())
		.send()
		.await;
	let delete = sdk.delete_object().bucket(bucket.to_string()).key(&delete_key).send().await;
	assert_eq!(control("barrier/release", json!({"route":"B","barrier":barrier})).await, 200);
	put.unwrap();
	delete.unwrap();
	tokio::time::timeout(Duration::from_secs(30),async {loop {
		let ready:bool=db.query_one(
			"SELECT inventory_complete AND (SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=ANY($2) AND r.state='verified')=4 FROM virtual_bucket WHERE id=$1",
			&[&bucket,&vec![put_key.as_bytes(),delete_key.as_bytes()]],
		).await.unwrap().get(0);
		if ready {break;} tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.expect("baseline must retain foreground decisions and repair their native effects");
	let listed = sdk.list_objects_v2().bucket(bucket.to_string()).prefix(&prefix).send().await.unwrap();
	assert_eq!(listed.contents().len(), 1);
	assert_eq!(listed.contents()[0].key(), Some(put_key.as_str()));
	for native in [&a, &b] {
		let got = native.client.get_object().bucket(&native.descriptor.bucket).key(&put_key).send().await.unwrap();
		assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), b"foreground-new");
		let missing = native
			.client
			.get_object()
			.bucket(&native.descriptor.bucket)
			.key(&delete_key)
			.send()
			.await
			.unwrap_err();
		assert_eq!(missing.code(), Some("NoSuchKey"));
		for key in [&put_key, &delete_key] {
			native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
		}
	}
	assert_eq!(control("fault/clear", json!({"route":"B"})).await, 200);
	drop(db);
	f.stop().await;
}
