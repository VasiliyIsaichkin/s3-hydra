use super::support::Database;
use prost::Message;
use s3_hydra::replication::{self as p, heads};
use uuid::Uuid;
#[tokio::test]
async fn p13_historical_retired_resolution_receipt_preserves_author_without_acknowledging_new_identity() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let key = b"retired-receipt.jpg".to_vec();
	let [a, b] = [Uuid::new_v4(), Uuid::new_v4()];
	let replacement = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'retired-receipt')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	for id in [a, b] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,logical_last_modified) VALUES($1,$2,$3,$4,$1,'put',$5,clock_timestamp())", &[&id,&bucket,&key,&vec![0u8;32],&db.context.site]).await.unwrap();
	}
	heads::merge(&tx, db.context, bucket, &key, &[a, b]).await.unwrap();
	let r = tx
		.query_one("SELECT resolution_id,covered_hash,policy_bytes FROM head_resolution", &[])
		.await
		.unwrap();
	let id: Uuid = r.get(0);
	tx.execute("UPDATE site SET deleted=true WHERE id=$1", &[&db.secondary]).await.unwrap();
	tx.execute("INSERT INTO site(id,name) VALUES($1,'replacement')", &[&replacement]).await.unwrap();
	let value = p::ResolutionReceipt {
		resolution_id: id.as_bytes().to_vec(),
		site_id: db.secondary.as_bytes().to_vec(),
		covered_set_sha256: r.get(1),
		observed_policy: Some(p::PolicyContext::decode(r.get::<_, Vec<u8>>(2).as_slice()).unwrap()),
		clock: Some(p::Clock {
			site_id: db.secondary.as_bytes().to_vec(),
			..Default::default()
		}),
		applied_frontier: vec![],
	};
	assert!(
		p::resolution::receipt(&tx, db.context, &value).await.is_err(),
		"ordinary live application must continue denying a retired identity"
	);
	p::resolution::receipt_historical(&tx, db.context, &value)
		.await
		.expect("verified old history keeps the original receipt author");
	assert_eq!(
		tx.query_one(
			"SELECT count(*) FROM head_resolution_receipt WHERE resolution_id=$1 AND site_id=$2",
			&[&id, &db.secondary]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		1
	);
	assert_eq!(
		tx.query_one(
			"SELECT count(*) FROM head_resolution_receipt WHERE resolution_id=$1 AND site_id=$2",
			&[&id, &replacement]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		0
	);
	assert!(
		!tx.query_one("SELECT settled FROM head_resolution WHERE resolution_id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, bool>(0),
		"an old receipt cannot stand in for the fresh site's acknowledgement"
	);
	tx.rollback().await.unwrap();
}
