use super::{
	data::{lb_client, own_key, source},
	support::Fixture,
};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_union_service_imports_both_sources_and_repairs_missing_copies() {
	union(false).await;
}

#[tokio::test]
async fn t09_union_transient_catalog_failure_releases_unpublished_key_lease() {
	union(true).await;
}

async fn union(fail_catalog_once: bool) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (b_id, b) = source(&f, bucket, 1).await;
	let unique = Uuid::new_v4();
	let objects = [
		(format!("archive/{unique}/original.bin"), b"archive-bytes".as_slice()),
		(format!("{unique}.jpg"), b"root-image".as_slice()),
		(format!("same-{unique}"), b"identical-existing".as_slice()),
	];
	for (index, (key, bytes)) in objects.iter().enumerate() {
		let targets = if index == 0 {
			vec![&a]
		} else if index == 1 {
			vec![&b]
		} else {
			vec![&a, &b]
		};
		for native in targets {
			native
				.client
				.put_object()
				.bucket(&native.descriptor.bucket)
				.key(key)
				.content_type("application/x-hydra-test")
				.metadata("user-field", "original")
				.body(bytes.to_vec().into())
				.send()
				.await
				.unwrap();
		}
	}
	if fail_catalog_once {
		f.owner
			.get()
			.await
			.unwrap()
			.batch_execute(
				"CREATE SEQUENCE inventory_insert_once; GRANT USAGE ON SEQUENCE inventory_insert_once TO hydra_runtime;
			CREATE FUNCTION fail_inventory_once() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN IF nextval('inventory_insert_once')=1 THEN
			RAISE EXCEPTION 'controlled inventory catalog failure' USING ERRCODE='40001'; END IF; RETURN NEW; END $$;
			CREATE TRIGGER inventory_insert_once BEFORE INSERT ON object_head FOR EACH ROW EXECUTE FUNCTION fail_inventory_once();",
			)
			.await
			.unwrap();
	}
	let mut db = f.state.pool.get().await.unwrap();
	let tx = db.transaction().await.unwrap();
	for id in [a_id, b_id] {
		tx.execute(
			"UPDATE bucket_source SET applied_state='initializing',observe_external=false WHERE source_id=$1",
			&[&id],
		)
		.await
		.unwrap();
		tx.execute(
			"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_attach','running')",
			&[&Uuid::new_v4(), &id, &bucket],
		)
		.await
		.unwrap();
	}
	tx.execute("UPDATE virtual_bucket SET inventory_complete=false WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(db);
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let ready=tokio::time::timeout(Duration::from_secs(25),async{loop{
        let db=f.state.pool.get().await.unwrap();
        let complete:bool=db.query_one("SELECT inventory_complete FROM virtual_bucket WHERE id=$1",&[&bucket]).await.unwrap().get(0);
        let mut copies=true;
        for(key,_)in &objects {let n:i64=db.query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);copies&=n==2;}
        if complete&&copies{break;}drop(db);tokio::time::sleep(Duration::from_millis(25)).await;
    }}).await;
	let mut exact = true;
	if ready.is_err() {
		let rows = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query("SELECT state,blocked_reason,attempt_count FROM repair_job WHERE state<>'complete'", &[])
			.await
			.unwrap();
		eprintln!(
			"union_pending_jobs:{:?}",
			rows.iter()
				.map(|r| (r.get::<_, String>(0), r.get::<_, Option<String>>(1), r.get::<_, i64>(2)))
				.collect::<Vec<_>>()
		);
	}
	for (key, bytes) in &objects {
		if ready.is_ok() {
			let got = sdk.get_object().bucket(bucket.to_string()).key(key).send().await.unwrap();
			assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), *bytes);
		}
		for native in [&a, &b] {
			let value = native.client.get_object().bucket(&native.descriptor.bucket).key(key).send().await;
			match value {
				Ok(value) => {
					exact &= value.content_type() == Some("application/x-hydra-test")
						&& value.metadata().is_some_and(|m| m.get("user-field").map(String::as_str) == Some("original"))
						&& value.body.collect().await.unwrap().into_bytes().as_ref() == *bytes;
				}
				Err(_) => exact = false,
			}
			native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
		}
	}
	f.stop().await;
	assert!(
		ready.is_ok() && exact,
		"service must build and replicate union with original Key, bytes and metadata even with observation disabled"
	);
}
