use super::cache;
use s3_hydra::{
	objects::model::Properties,
	replication::capture_multipart,
	state::auxiliary_receipts::{self as receipts, Key},
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn p13_aux_restore_does_not_hold_projection_facts_while_waiting_for_the_next_source() {
	let (db, _, bucket, _, sources) = cache::setup().await;
	let source_a = sources[0].id;
	let source_b = Uuid::new_v4();
	let upload = Uuid::new_v4();
	let principal = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO source_connection SELECT (jsonb_populate_record(NULL::source_connection,to_jsonb(s)||jsonb_build_object('id',$2::uuid,'bucket_name','second-owned-fixture'))).* FROM source_connection s WHERE id=$1", &[&source_a,&source_b]).await.unwrap();
	tx.execute("INSERT INTO s3_principal(id,label,state) VALUES($1,'aux-lock-order','active')", &[&principal])
		.await
		.unwrap();
	tx.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,state,metadata,policy_context,expected_parents,anchor_sources) VALUES($1,$2,'lock-order.jpg'::bytea,$3,'creating',$4,'{}','{}','{}')", &[&upload,&bucket,&principal,&serde_json::to_value(Properties::default()).unwrap()]).await.unwrap();
	for source in [source_a, source_b] {
		tx.execute("INSERT INTO multipart_source(upload_id,source_id,native_part_etags,generation,config_generation,credential_generation,state) VALUES($1,$2,'{}',0,1,1,'create_dispatched')", &[&upload,&source]).await.unwrap();
		receipts::prepare(
			&tx,
			Key {
				kind: "create",
				subject: upload,
				source,
				ordinal: 0,
			},
			1,
			&json!({}),
		)
		.await
		.unwrap();
	}
	capture_multipart::session(&tx, db.context, upload).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	for source in [source_a, source_b] {
		receipts::record(
			&db.pool,
			Key {
				kind: "create",
				subject: upload,
				source,
				ordinal: 0,
			},
			&json!({"phase":"open","nativeUpload":source.to_string(),"error":null}),
		)
		.await
		.unwrap();
	}
	let mut foreground = db.pool.get().await.unwrap();
	let tx = foreground.transaction().await.unwrap();
	let pid: i32 = tx.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
	tx.query_one(
		"SELECT source_id FROM multipart_source WHERE upload_id=$1 AND source_id=$2 FOR UPDATE",
		&[&upload, &source_b],
	)
	.await
	.unwrap();
	let pool = db.pool.clone();
	let context = db.context;
	let restorer = tokio::spawn(async move { receipts::restore_with_context(&pool, 4, Some(context)).await });
	let monitor = db.owner.get().await.unwrap();
	tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			if monitor
				.query_one("SELECT EXISTS(SELECT 1 FROM pg_stat_activity a WHERE $1=ANY(pg_blocking_pids(a.pid)))", &[&pid])
				.await
				.unwrap()
				.get::<_, bool>(0)
			{
				break;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
	})
	.await
	.expect("restorer reaches the owned source-row barrier");
	let captured = tokio::time::timeout(Duration::from_secs(5), capture_multipart::session(&tx, db.context, upload)).await;
	let success = matches!(&captured, Ok(Ok(())));
	if success {
		tx.commit().await.unwrap();
	} else {
		tx.rollback().await.unwrap();
	}
	let restored = tokio::time::timeout(Duration::from_secs(5), restorer).await.unwrap().unwrap();
	assert!(
		success,
		"foreground capture must not deadlock with the next source in the restore batch: {captured:?}"
	);
	assert_eq!(restored.unwrap(), 2);
}
