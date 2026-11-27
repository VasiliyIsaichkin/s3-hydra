use super::{control, data::source, support::Fixture};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_union_interrupted_page_is_replayed_without_duplicate_revisions() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (_, b) = source(&f, bucket, 1).await;
	let unique = Uuid::new_v4();
	let keys: Vec<_> = (0..70).map(|n| format!("000-0000-{unique}-{n:03}")).collect();
	for (n, key) in keys.iter().enumerate() {
		a.client
			.put_object()
			.bucket(&a.descriptor.bucket)
			.key(key)
			.body(format!("original-{n}-{unique}").into_bytes().into())
			.send()
			.await
			.unwrap();
	}
	let barrier = format!("page-{unique}");
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"barrier","barrier":barrier,"method":"HEAD","path":format!("/{}/{}",a.descriptor.bucket,keys[7])}})
		)
		.await,
		200
	);
	let db = f.state.pool.get().await.unwrap();
	db.execute(
		"UPDATE bucket_source SET applied_state='initializing',observe_external=false WHERE source_id=$1",
		&[&a_id],
	)
	.await
	.unwrap();
	db.execute("UPDATE virtual_bucket SET inventory_complete=false WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	db.execute(
		"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_attach','running')",
		&[&Uuid::new_v4(), &a_id, &bucket],
	)
	.await
	.unwrap();
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
	let owner: Uuid = db
		.query_one(
			"SELECT j.lease_owner FROM inventory_job j JOIN bucket_source b ON b.id=j.binding_id WHERE b.source_id=$1",
			&[&a_id],
		)
		.await
		.unwrap()
		.get(0);
	let partial: i64 = db
		.query_one(
			"SELECT count(*) FROM object_head WHERE bucket_id=$1 AND key_bytes=ANY($2)",
			&[&bucket, &keys.iter().take(7).map(|k| k.as_bytes()).collect::<Vec<_>>()],
		)
		.await
		.unwrap()
		.get(0);
	assert!(partial > 0, "some candidate transactions must precede the page checkpoint");
	let manifest: Value = serde_json::from_str(&std::fs::read_to_string(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let name = manifest["processes"]
		.as_array()
		.unwrap()
		.iter()
		.find(|p| p["instanceId"].as_str() == Some(owner.to_string().as_str()))
		.unwrap()["name"]
		.as_str()
		.unwrap();
	let index = name.strip_prefix("hydra-").unwrap().parse::<usize>().unwrap();
	assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	db.execute(
		"UPDATE inventory_job SET lease_until=clock_timestamp()-interval '1 second' WHERE lease_owner=$1",
		&[&owner],
	)
	.await
	.unwrap();
	db.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE owner_instance=$1",
		&[&owner],
	)
	.await
	.unwrap();
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
	tokio::time::timeout(Duration::from_secs(40),async {loop {
		let ready:bool=db.query_one("SELECT inventory_complete AND (SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=ANY($2) AND r.state='verified')=140 FROM virtual_bucket WHERE id=$1",&[&bucket,&keys.iter().map(|k|k.as_bytes()).collect::<Vec<_>>()]).await.unwrap().get(0);
		if ready {break;} tokio::time::sleep(Duration::from_millis(25)).await;
	}}).await.expect("another instance must replay the unfinished page and finish all pages");
	let counts: i64 = db
		.query_one(
			"SELECT count(*) FROM object_revision WHERE bucket_id=$1 AND key_bytes=ANY($2)",
			&[&bucket, &keys.iter().map(|k| k.as_bytes()).collect::<Vec<_>>()],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(counts, 70, "replayed candidates must retain one logical revision each");
	for (n, key) in keys.iter().enumerate() {
		for native in [&a, &b] {
			let got = native.client.get_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
			assert_eq!(
				got.body.collect().await.unwrap().into_bytes().as_ref(),
				format!("original-{n}-{unique}").as_bytes()
			);
			native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
		}
	}
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	assert_eq!(control("restart", json!({"index":index})).await, 200);
	drop(db);
	f.stop().await;
}
