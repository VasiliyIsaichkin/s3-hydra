use super::support::Database;
use s3_hydra::replication::{self as p, multipart_owner};
use uuid::Uuid;

#[tokio::test]
async fn p12_handoff_closes_dispatch_and_unknown_never_expires_into_grant() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let principal = Uuid::new_v4();
	let upload = Uuid::new_v4();
	let source = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-mpu')", &[&bucket])
		.await
		.unwrap();
	tx.execute("INSERT INTO s3_principal(id,label,state) VALUES($1,'P12','active')", &[&principal])
		.await
		.unwrap();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost:10','https://localhost:10','owned','test','path')",&[&source]).await.unwrap();
	tx.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,state,metadata,policy_context,expected_parents,anchor_sources,origin_site_id) VALUES($1,$2,'photo.jpg'::bytea,$3,'open','{}','{}','{}','{}',$4)",&[&upload,&bucket,&principal,&db.context.site]).await.unwrap();
	tx.execute(
		"INSERT INTO multipart_source(upload_id,source_id,generation,config_generation,state,native_part_etags) VALUES($1,$2,0,0,'create_dispatched','{}')",
		&[&upload, &source],
	)
	.await
	.unwrap();
	let transfer = multipart_owner::start(&tx, db.context, upload, db.secondary).await.unwrap();
	assert!(!multipart_owner::permits(&*tx, upload, false).await.unwrap());
	assert!(
		multipart_owner::permits(&*tx, upload, true).await.unwrap(),
		"terminal receipts may still drain on the owner"
	);
	assert!(
		multipart_owner::grant(&tx, db.context, transfer).await.unwrap().is_none(),
		"unknown dispatched Create cannot become a grant"
	);
	assert_eq!(
		tx.query_one("SELECT owner_epoch FROM multipart_upload WHERE logical_upload_id=$1", &[&upload])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	let foreign = p::journal::Context {
		site: db.secondary,
		..db.context
	};
	assert!(
		multipart_owner::start(&tx, foreign, upload, db.context.site).await.is_err(),
		"other site cannot take ownership by timeout"
	);
	tx.execute("UPDATE multipart_source SET state='open' WHERE upload_id=$1", &[&upload])
		.await
		.unwrap();
	assert!(
		multipart_owner::grant(&tx, db.context, transfer).await.unwrap().is_none(),
		"terminal requests with no complete anchor remain paused"
	);
	assert_eq!(
		tx.query_one("SELECT reason FROM multipart_handoff WHERE id=$1", &[&transfer])
			.await
			.unwrap()
			.get::<_, String>(0),
		"NoCompleteAnchor"
	);
}
