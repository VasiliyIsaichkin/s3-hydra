use super::cache;
use s3_hydra::state::auxiliary_receipts::{self as receipts, Key};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn p13_foreground_create_accepts_the_same_result_already_adopted_by_resolver_without_replay() {
	let (db, _, bucket, _, sources) = cache::setup().await;
	let source = sources[0].id;
	let upload = Uuid::new_v4();
	let principal = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO s3_principal(id,label,state) VALUES($1,'create-adoption','active')", &[&principal])
		.await
		.unwrap();
	tx.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,state,metadata,policy_context,expected_parents,anchor_sources) VALUES($1,$2,'create.jpg'::bytea,$3,'creating','{}','{}','{}','{}')", &[&upload,&bucket,&principal]).await.unwrap();
	tx.execute("INSERT INTO multipart_source(upload_id,source_id,native_part_etags,generation,config_generation,credential_generation,state) VALUES($1,$2,'{}',0,1,1,'create_dispatched')", &[&upload,&source]).await.unwrap();
	let key = Key {
		kind: "create",
		subject: upload,
		source,
		ordinal: 0,
	};
	receipts::prepare(&tx, key, 1, &json!({})).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	receipts::record(&db.pool, key, &json!({"phase":"open","nativeUpload":"owned-confirmed","error":null}))
		.await
		.unwrap();
	assert_eq!(receipts::restore(&db.pool, 4).await.unwrap(), 1);
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	assert!(
		receipts::finalize_create(&tx, key, Some("owned-confirmed"), "open", None).await.unwrap(),
		"the exact already-adopted success is still a foreground success"
	);
	assert!(!receipts::finalize_create(&tx, key, Some("different"), "open", None).await.unwrap());
	tx.execute("UPDATE multipart_source SET generation=1 WHERE upload_id=$1", &[&upload])
		.await
		.unwrap();
	assert!(
		!receipts::finalize_create(&tx, key, Some("owned-confirmed"), "open", None).await.unwrap(),
		"a later generation is not an identical retry"
	);
	tx.rollback().await.unwrap();
}

#[tokio::test]
async fn p13_restoring_an_already_recorded_old_part_does_not_replace_newer_native_mapping() {
	let (db, _, bucket, profile, sources) = cache::setup().await;
	let source = sources[0].id;
	let upload = Uuid::new_v4();
	let principal = Uuid::new_v4();
	let part = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let generation = receipts::guard(&tx, Some(1)).await.unwrap();
	let material: Uuid = tx
		.query_one("SELECT key_material_id FROM backend_credential WHERE profile_id=$1", &[&profile])
		.await
		.unwrap()
		.get(0);
	tx.execute("INSERT INTO s3_principal(id,label,state) VALUES($1,'aux-restore','active')", &[&principal])
		.await
		.unwrap();
	tx.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,state,metadata,policy_context,expected_parents,anchor_sources) VALUES($1,$2,'photo.jpg'::bytea,$3,'open','{}','{}','{}','{}')", &[&upload,&bucket,&principal]).await.unwrap();
	let latest = json!({"1":{"generation":2,"etag":"newer","size":3,"sha256":vec![2u8;32]}});
	tx.execute("INSERT INTO multipart_source(upload_id,source_id,native_upload_id,native_part_etags,generation,config_generation,credential_generation,state) VALUES($1,$2,'native-owned',$3,0,1,1,'open')", &[&upload,&source,&latest]).await.unwrap();
	tx.execute("INSERT INTO multipart_part_write(id,upload_id,part_number,generation,session_generation,owner_instance,material_id,expected_length,state,lease_until) VALUES($1,$2,1,1,0,$3,$4,3,'accepted',clock_timestamp())", &[&part,&upload,&Uuid::new_v4(),&material]).await.unwrap();
	tx.execute("INSERT INTO multipart_part_native(write_id,source_id,upload_generation,native_upload_id,config_generation,credential_generation,state,native_etag) VALUES($1,$2,0,'native-owned',1,1,'dispatched','older')", &[&part,&source]).await.unwrap();
	let key = Key {
		kind: "part",
		subject: part,
		source,
		ordinal: 0,
	};
	receipts::prepare(&tx, key, generation, &json!({"upload":upload,"uploadGeneration":0}))
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	receipts::record(&db.pool, key, &json!({"phase":"received","etag":"older","sha256":vec![1u8;32]}))
		.await
		.unwrap();
	assert_eq!(receipts::restore(&db.pool, 4).await.unwrap(), 1);
	let c = db.pool.get().await.unwrap();
	let actual: serde_json::Value = c
		.query_one(
			"SELECT native_part_etags FROM multipart_source WHERE upload_id=$1 AND source_id=$2",
			&[&upload, &source],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(actual, latest, "revisiting a historical raw receipt must not replace a newer accepted mapping");
	drop(c);
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	assert!(
		receipts::finalize_part(&tx, key, "received", Some("older"), None).await.unwrap(),
		"foreground may finalize its exact raw result already adopted by resolver"
	);
	assert!(!receipts::finalize_part(&tx, key, "received", Some("different"), None).await.unwrap());
	let actual: serde_json::Value = tx
		.query_one(
			"SELECT native_part_etags FROM multipart_source WHERE upload_id=$1 AND source_id=$2",
			&[&upload, &source],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(actual, latest, "raw part finalize cannot accept or replace a later logical mapping");
	tx.rollback().await.unwrap();
}
