use super::{
	control,
	data::{lb_client, own_key, source},
	support::Fixture,
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_union_newer_native_candidate_wins_after_the_older_source_was_imported() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (b_id, b) = source(&f, bucket, 1).await;
	let key = format!("000-0000-conflict-{}", Uuid::new_v4());
	a.client
		.put_object()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.body(b"older-a".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"delay","delayMs":1500,"method":"PUT","path":format!("/{}/{key}",b.descriptor.bucket)}})
		)
		.await,
		200
	);
	b.client
		.put_object()
		.bucket(&b.descriptor.bucket)
		.key(&key)
		.body(b"newer-b".to_vec().into())
		.send()
		.await
		.unwrap();
	let ah = a.client.head_object().bucket(&a.descriptor.bucket).key(&key).send().await.unwrap();
	let bh = b.client.head_object().bucket(&b.descriptor.bucket).key(&key).send().await.unwrap();
	assert!(
		bh.last_modified().unwrap() > ah.last_modified().unwrap(),
		"native clock control must establish a strict order before testing reconciliation"
	);
	let barrier = format!("conflict-{key}");
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"barrier","barrier":barrier,"method":"GET","queryKey":"list-type"}})
		)
		.await,
		200
	);
	let db = f.state.pool.get().await.unwrap();
	for id in [a_id, b_id] {
		db.execute(
			"UPDATE bucket_source SET applied_state='initializing',observe_external=false WHERE source_id=$1",
			&[&id],
		)
		.await
		.unwrap();
		db.execute(
			"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_attach','running')",
			&[&Uuid::new_v4(), &id, &bucket],
		)
		.await
		.unwrap();
	}
	db.execute("UPDATE virtual_bucket SET inventory_complete=false WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	assert_eq!(control("barrier/wait", json!({"route":"B","barrier":barrier})).await, 200);
	tokio::time::timeout(Duration::from_secs(20),async {loop {
		let imported:bool=db.query_one("SELECT EXISTS(SELECT 1 FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.origin_source_id=$3)",&[&bucket,&key.as_bytes(),&a_id]).await.unwrap().get(0);
		if imported {break;} tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.expect("A must be the imported baseline before B responds");
	assert_eq!(control("barrier/release", json!({"route":"B","barrier":barrier})).await, 200);
	tokio::time::timeout(Duration::from_secs(25),async {loop {
		let ready:bool=db.query_one("SELECT inventory_complete AND EXISTS(SELECT 1 FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND h.state='live' AND r.origin_source_id=$3 AND (SELECT count(*) FROM replica_state s WHERE s.revision_id=r.id AND s.state='verified')=2) FROM virtual_bucket WHERE id=$1",&[&bucket,&key.as_bytes(),&b_id]).await.unwrap().get(0);
		if ready {break;} tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.expect("newer B must replace the older baseline and repair A");
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let got = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), b"newer-b");
	for native in [&a, &b] {
		let got = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
		assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), b"newer-b");
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	assert_eq!(control("fault/clear", json!({"route":"B"})).await, 200);
	drop(db);
	f.stop().await;
}
