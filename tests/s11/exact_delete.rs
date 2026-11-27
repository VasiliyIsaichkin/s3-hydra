use super::support::Database;
use s3_hydra::{
	replication::capture,
	state::{
		operations,
		types::{ObjectKey, OperationKind, Prepare},
		version_deletion,
	},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[tokio::test]
async fn p11_exact_delete_captures_terminal_facts_atomically() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let source = Uuid::new_v4();
	let old = Uuid::new_v4();
	let version = Uuid::new_v4();
	let key = ObjectKey::new(b"delete-history.jpg".to_vec()).unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'exact-delete')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost:10','https://localhost:10','exact','test','path')",&[&source]).await.unwrap();
	tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,metadata,bytes_count,sha256,logical_etag,logical_last_modified) VALUES($1,$2,$3,$4,$5,'put',$6,$7,0,$8,'\"old\"',clock_timestamp())",&[&old,&bucket,&key.bytes(),&key.hash(),&version,&db.context.site,&json!({"metadata":{}}),&Sha256::digest([]).to_vec()]).await.unwrap();
	tx.execute(
		"INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id) VALUES($1,$2,$3,$4)",
		&[&old, &bucket, &key.bytes(), &version.to_string()],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state) VALUES($1,$2,$3,$4,'live')",
		&[&bucket, &key.bytes(), &key.hash(), &old],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,state) VALUES($1,$2,$3,'native-old','verified')",
		&[&old, &source, &version],
	)
	.await
	.unwrap();
	capture::object(&tx, db.context, old, old).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let lease = operations::prepare(
		&db.pool,
		&Prepare {
			id: Uuid::new_v4(),
			bucket,
			key,
			site: db.context.site,
			owner: Uuid::new_v4(),
			kind: OperationKind::DeleteVersion,
			request_digest: [0; 32],
			expected_parents: vec![old],
		},
		30000,
	)
	.await
	.unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"UPDATE operation SET policy_context=policy_context||jsonb_build_object('targetRevision',$2::text) WHERE id=$1",
		&[&lease.operation, &old.to_string()],
	)
	.await
	.unwrap();
	let revision = version_deletion::commit(&tx, &lease, source, Uuid::new_v4(), db.context.site).await.unwrap();
	capture::object(&tx, db.context, revision, lease.operation)
		.await
		.expect("exact deletion terminal facts must be capturable in the original transaction");
	tx.commit().await.unwrap();
}
