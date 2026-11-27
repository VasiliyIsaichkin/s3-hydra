use super::cache;
use s3_hydra::state::auxiliary_receipts::{self as receipts, Key};
use serde_json::json;
use uuid::Uuid;
#[tokio::test]
async fn p13_foreign_auxiliary_receipt_restores_truth_without_reauthoring_the_shadow_session() {
	let (db, _, bucket, _, sources) = cache::setup().await;
	let source = sources[0].id;
	let upload = Uuid::new_v4();
	let principal = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO s3_principal(id,label,state) VALUES($1,'foreign-raw','active')", &[&principal])
		.await
		.unwrap();
	tx.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,state,metadata,policy_context,expected_parents,anchor_sources,origin_site_id,owner_site_id) VALUES($1,$2,'foreign.jpg'::bytea,$3,'creating',$4,'{}','{}','{}',$5,$5)", &[&upload,&bucket,&principal,&serde_json::to_value(s3_hydra::objects::model::Properties::default()).unwrap(),&db.secondary]).await.unwrap();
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
	receipts::record(&db.pool, key, &json!({"phase":"open","nativeUpload":"foreign-confirmed","error":null}))
		.await
		.unwrap();
	let c = db.pool.get().await.unwrap();
	let before: i64 = c.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get(0);
	drop(c);
	assert_eq!(receipts::restore_with_context(&db.pool, 4, Some(db.context)).await.unwrap(), 1);
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get::<_, i64>(0),
		before,
		"native truth adoption is not permission to forge the foreign owner's event"
	);
	assert_eq!(
		c.query_one(
			"SELECT native_upload_id FROM multipart_source WHERE upload_id=$1 AND source_id=$2",
			&[&upload, &source]
		)
		.await
		.unwrap()
		.get::<_, String>(0),
		"foreign-confirmed"
	);
}
