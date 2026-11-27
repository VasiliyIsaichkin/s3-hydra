use super::cache;
use prost::Message;
use s3_hydra::{
	objects::model::Properties,
	replication::{self as p, capture_multipart},
};
use uuid::Uuid;

#[tokio::test]
async fn p13_old_self_origin_multipart_fact_cannot_replace_newer_local_overlay() {
	let (db, _, bucket, _, sources) = cache::setup().await;
	let upload = Uuid::new_v4();
	let principal = Uuid::new_v4();
	let source = sources[0].id;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO s3_principal(id,label,state) VALUES($1,'local-overlay','active')", &[&principal])
		.await
		.unwrap();
	tx.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,state,metadata,policy_context,expected_parents,anchor_sources) VALUES($1,$2,'overlay.jpg'::bytea,$3,'creating',$4,'{}','{}','{}')", &[&upload,&bucket,&principal,&serde_json::to_value(Properties::default()).unwrap()]).await.unwrap();
	tx.execute("INSERT INTO multipart_source(upload_id,source_id,native_part_etags,generation,config_generation,credential_generation,state) VALUES($1,$2,'{}',0,$3,$4,'create_dispatched')", &[&upload,&source,&sources[0].config,&sources[0].credential]).await.unwrap();
	capture_multipart::session(&tx, db.context, upload).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let c = db.pool.get().await.unwrap();
	let old = c
		.query("SELECT payload FROM outbox_event WHERE payload_format='protobuf_event_v1'", &[])
		.await
		.unwrap()
		.into_iter()
		.map(|r| p::EventPayload::decode(r.get::<_, Vec<u8>>(0).as_slice()).unwrap())
		.find(|v| matches!(v.record.as_ref(),Some(p::event_payload::Record::MultipartSource(s))if s.upload_id==upload.as_bytes()))
		.unwrap();
	drop(c);
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"UPDATE multipart_source SET native_upload_id='known-local',state='open' WHERE upload_id=$1",
		&[&upload],
	)
	.await
	.unwrap();
	tx.execute(
		"UPDATE multipart_upload SET state='open',anchor_sources=$2 WHERE logical_upload_id=$1",
		&[&upload, &vec![source]],
	)
	.await
	.unwrap();
	capture_multipart::session(&tx, db.context, upload).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	p::project_multipart::apply(&tx, db.context, &old)
		.await
		.expect("old self-origin state in a donor snapshot must not erase the newer local overlay");
	let r = tx
		.query_one(
			"SELECT native_upload_id,state FROM multipart_source WHERE upload_id=$1 AND source_id=$2",
			&[&upload, &source],
		)
		.await
		.unwrap();
	assert_eq!(r.get::<_, String>(0), "known-local");
	assert_eq!(r.get::<_, String>(1), "open");
	tx.rollback().await.unwrap();
}
