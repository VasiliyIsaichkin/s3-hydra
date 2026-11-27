use super::support::{Database, evidence};
use s3_hydra::replication::{self as p, apply, capture_multipart, journal, receive};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn p11_multipart_context_checksums_and_unknown_outcomes() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let source = Uuid::new_v4();
	let unavailable = Uuid::new_v4();
	let principal = Uuid::new_v4();
	let material = Uuid::new_v4();
	let secret = Uuid::new_v4();
	let upload = Uuid::new_v4();
	let part = Uuid::new_v4();
	let metadata = json!({"content_type":"image/jpeg","content_encoding":null,"content_disposition":null,"cache_control":null,"metadata":{}});
	let authorization = json!({"material":material,"checks":[{"bucket":bucket,"operation":"multipart_write"},{"bucket":bucket,"operation":"get_version"}]});
	let hash = Sha256::digest(b"part-data").to_vec();
	let checksum =
		json!({"contract":{"algorithm":"SHA256","kind":"Composite"},"value":base64::Engine::encode(&base64::engine::general_purpose::STANDARD,&hash)});
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p11-mpu')", &[&bucket])
		.await
		.unwrap();
	tx.execute("INSERT INTO s3_principal(id,label,state) VALUES($1,'P11','active')", &[&principal])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext) VALUES($1,'own_key',$2,'credential_aead_v1',$3,$4,$5)",
		&[&secret, &material, &db.keyring.active, &vec![0u8; 12], &vec![0u8; 32]],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind) VALUES($1,'P11-unit-key',$2,'own')",
		&[&material, &secret],
	)
	.await
	.unwrap();
	for (id, name) in [(source, "local-a"), (unavailable, "local-b")] {
		tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost:10','https://localhost:10',$2,'test','path')",&[&id,&name]).await.unwrap();
	}
	tx.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,state,metadata,policy_context,expected_parents,anchor_sources,created_by_material,checksum_contract,completion_contract_version,origin_site_id,acknowledged_manifest_revision) VALUES($1,$2,'photo.jpg'::bytea,$3,'open',$4,'{}','{}',$5,$6,$7,2,$8,1)",&[&upload,&bucket,&principal,&metadata,&vec![source],&material,&checksum["contract"],&db.context.site]).await.unwrap();
	for (id, native, state) in [(source, Some("native-upload"), "open"), (unavailable, None, "create_dispatched")] {
		tx.execute("INSERT INTO multipart_source(upload_id,source_id,native_upload_id,native_part_etags,generation,config_generation,credential_generation,state) VALUES($1,$2,$3,$4,0,0,0,$5)",&[&upload,&id,&native,&if native.is_some(){json!({"1":{"generation":1,"etag":"native-etag","size":9,"sha256":hash}})}else{json!({})},&state]).await.unwrap();
	}
	tx.execute("INSERT INTO multipart_part_write(id,upload_id,part_number,generation,session_generation,owner_instance,material_id,expected_length,state,lease_until,logical_etag,md5,sha256,authorization_context,checksum) VALUES($1,$2,1,1,0,$3,$4,9,'accepted',clock_timestamp(),'\"logical\"',$5,$6,$7,$8)",&[&part,&upload,&Uuid::new_v4(),&material,&vec![1u8;16],&hash,&authorization,&checksum]).await.unwrap();
	tx.execute("INSERT INTO multipart_part(upload_id,part_number,generation,part_revision_id,size,logical_etag,md5,sha256,current,checksum) VALUES($1,1,1,$2,9,'\"logical\"',$3,$4,true,$5)",&[&upload,&part,&vec![1u8;16],&hash,&checksum]).await.unwrap();
	tx.execute("INSERT INTO multipart_part_native(write_id,source_id,upload_generation,native_upload_id,config_generation,credential_generation,state,native_etag) VALUES($1,$2,0,'native-upload',0,0,'received','native-etag')",&[&part,&source]).await.unwrap();
	capture_multipart::session(&tx, db.context, upload).await.unwrap();
	capture_multipart::part(&tx, db.context, part).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	drop(c);
	let Some(p::journal_result::Result::Batch(batch)) = journal::pull(&db.pool, epoch, 0, 100, 1048576).await.unwrap().result else {
		panic!()
	};
	let c = db.owner.get().await.unwrap();
	c.batch_execute("TRUNCATE multipart_upload CASCADE").await.unwrap();
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&db.context.site])
		.await
		.unwrap();
	drop(c);
	let receiver = journal::Context {
		site: db.secondary,
		..db.context
	};
	receive::accept(&db.pool, receiver, db.context.site, &batch, Duration::from_secs(86400))
		.await
		.unwrap();
	let applied = apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap();
	assert_eq!(applied, batch.events.len());
	let c = db.pool.get().await.unwrap();
	let row=c.query_one("SELECT w.owner_instance,w.lease_until IS NULL,w.peer_shadow,w.authorization_context,p.checksum,p.current FROM multipart_part_write w JOIN multipart_part p ON p.part_revision_id=w.id WHERE w.id=$1",&[&part]).await.unwrap();
	assert_eq!(row.get::<_, Option<Uuid>>(0), None);
	assert!(row.get::<_, bool>(1));
	assert!(row.get::<_, bool>(2));
	assert_eq!(row.get::<_, serde_json::Value>(3), authorization);
	assert_eq!(row.get::<_, serde_json::Value>(4), checksum);
	assert!(row.get::<_, bool>(5));
	let mapping: serde_json::Value = c
		.query_one(
			"SELECT native_part_etags FROM multipart_source WHERE upload_id=$1 AND source_id=$2",
			&[&upload, &source],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(mapping["1"]["sha256"], json!(hash));
	let row = c
		.query_one(
			"SELECT native_upload_id,state FROM multipart_source WHERE upload_id=$1 AND source_id=$2",
			&[&upload, &unavailable],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, Option<String>>(0), None);
	assert_eq!(row.get::<_, String>(1), "create_dispatched");
	evidence("T11-MULTIPART:authorization");
	evidence("T11-MULTIPART:checksums");
	evidence("T11-MULTIPART:unknown-preserved");
	evidence("T11-MULTIPART:accepted-parts");
}
