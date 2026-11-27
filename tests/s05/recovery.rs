use super::{
	auth::{client, own_key},
	publish::source,
	support::Fixture,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;
pub async fn control(action: &str, body: Value) -> Value {
	let address = std::env::var("HYDRA_S04_CONTROL").unwrap();
	let token = std::env::var("HYDRA_S04_TOKEN").unwrap();
	let mut stream = tokio::net::TcpStream::connect(&address).await.unwrap();
	let body = body.to_string();
	stream.write_all(format!("POST /{action} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
	let mut response = String::new();
	stream.read_to_string(&mut response).await.unwrap();
	assert!(response.starts_with("HTTP/1.1 200"));
	serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}

#[tokio::test]
async fn t05_recovery_completed_receipt_survives_kill_before_catalog_commit() {
	use super::auth::client;
	use sha2::{Digest, Sha256};
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let keys = own_key(&fixture, bucket, "read_write").await;
	let access = keys["sensitive"]["accessKeyId"].as_str().unwrap();
	let secret = keys["sensitive"]["secretAccessKey"].as_str().unwrap();
	let sdk = client(fixture.config.config.listeners.s3, access, secret);
	let object = format!("s05-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.body(b"before".to_vec().into())
		.send()
		.await
		.unwrap();
	let mut lock = fixture.state.pool.get().await.unwrap();
	let tx = lock.transaction().await.unwrap();
	tx.query_one(
		"SELECT head_revision_id FROM object_head WHERE bucket_id=$1 AND key_bytes=$2 FOR UPDATE",
		&[&bucket, &object.as_bytes()],
	)
	.await
	.unwrap();
	let writer = sdk.clone();
	let target = object.clone();
	let write = tokio::spawn(async move {
		writer
			.put_object()
			.bucket(bucket.to_string())
			.key(target)
			.body(b"after-native-complete".to_vec().into())
			.send()
			.await
	});
	tokio::time::timeout(std::time::Duration::from_secs(10),async{loop{
        let ready:bool=fixture.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.request_phase='native_completed' AND o.state='prepared')", &[&bucket,&object.as_bytes()]).await.unwrap().get(0);
        if ready{break}tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }}).await.expect("durable native receipt before blocked catalog commit");
	assert!(!write.is_finished(), "PG commit is required before ACK");
	control("stop", json!({"index":0,"hard":true})).await;
	tx.commit().await.unwrap();
	drop(lock);
	assert!(write.await.unwrap().is_err());
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &object.as_bytes()],
		)
		.await
		.unwrap();
	let expected = Sha256::digest(b"after-native-complete").to_vec();
	let recovered=tokio::time::timeout(std::time::Duration::from_secs(10),async{loop{
        let exists:bool=fixture.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.sha256=$3 AND h.state='live')", &[&bucket,&object.as_bytes(),&expected]).await.unwrap().get(0);
        if exists{break}tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }}).await;
	control("restart", json!({"index":0})).await;
	assert!(recovered.is_ok(), "another instance must finish the exact completed receipt after a kill");
	let read = sdk.get_object().bucket(bucket.to_string()).key(&object).send().await.unwrap();
	assert_eq!(read.body.collect().await.unwrap().into_bytes().as_ref(), b"after-native-complete");
	native
		.client
		.delete_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap();
	fixture.stop().await;
}

#[tokio::test]
async fn t05_fixture_native_mpu_preserves_existing_before_and_after_abort() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let object = format!("s05-{}", Uuid::new_v4());
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.body(b"original-native-bytes".to_vec().into())
		.send()
		.await
		.unwrap();
	let upload = native
		.client
		.create_multipart_upload()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let after_create = native.client.get_object().bucket(&native.descriptor.bucket).key(&object).send().await;
	assert!(after_create.is_ok(), "native fixture must retain the object before MPU Complete");
	native
		.client
		.abort_multipart_upload()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	let after_abort = native.client.get_object().bucket(&native.descriptor.bucket).key(&object).send().await;
	assert!(after_abort.is_ok(), "native fixture must retain the object after Abort");
	assert_eq!(
		after_abort.unwrap().body.collect().await.unwrap().into_bytes().as_ref(),
		b"original-native-bytes"
	);
	native
		.client
		.delete_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap();
	fixture.stop().await;
}

#[tokio::test]
async fn t05_recovery_known_staging_upload_is_cleaned_after_process_restart() {
	use s3_hydra::state::{
		operations,
		types::{ObjectKey, OperationKind, Prepare},
	};
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (source_id, native) = source(&fixture, bucket, 0).await;
	let object = format!("s05-{}", Uuid::new_v4());
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.body(b"previous".to_vec().into())
		.send()
		.await
		.unwrap();
	let request = Prepare {
		id: Uuid::new_v4(),
		bucket,
		key: ObjectKey::new(object.as_bytes().to_vec()).unwrap(),
		site: fixture.config.config.site_id,
		owner: Uuid::new_v4(),
		kind: OperationKind::Put,
		request_digest: [51; 32],
		expected_parents: vec![],
	};
	let lease = operations::prepare(&fixture.state.pool, &request, 60000).await.unwrap();
	let upload = native
		.client
		.create_multipart_upload()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	native
		.client
		.upload_part()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.upload_id(&upload)
		.part_number(1)
		.body(b"unfinished".to_vec().into())
		.send()
		.await
		.unwrap();
	fixture.state.pool.get().await.unwrap().execute("INSERT INTO mutation_attempt(id,operation_id,source_id,attempt,lease_token,expected_native_state,request_phase,verification_state,native_upload_id,config_generation,credential_generation) VALUES($1,$2,$3,0,$4,'{}','staging','pending',$5,0,0)", &[&Uuid::new_v4(),&lease.operation,&source_id,&lease.token,&upload]).await.unwrap();
	control("restart", json!({"index":0,"hard":true})).await;
	control("restart", json!({"index":1,"hard":true})).await;
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id=$1",
			&[&lease.operation],
		)
		.await
		.unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(10), async {
		loop {
			let state: String = fixture
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT state FROM operation WHERE id=$1", &[&lease.operation])
				.await
				.unwrap()
				.get(0);
			if state == "failed" {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	})
	.await
	.expect("T05-CLEANUP: another process must abort a known unpublished native MPU");
	let listed = native.client.list_multipart_uploads().bucket(&native.descriptor.bucket).send().await.unwrap();
	assert!(!listed.uploads().iter().any(|u| u.upload_id() == Some(upload.as_str())));
	let old = native.client.get_object().bucket(&native.descriptor.bucket).key(&object).send().await.unwrap();
	assert_eq!(old.body.collect().await.unwrap().into_bytes().as_ref(), b"previous");
	native
		.client
		.delete_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap();
	fixture.stop().await;
}

#[tokio::test]
async fn t05_recovery_readback_does_not_invent_physical_fencing() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	let bytes = b"lost completed response";
	control(
		"fault",
		json!({"route":"A","fault":{"kind":"lost-response-after-commit","method":"PUT","path":format!("/local-a/{object}")}}),
	)
	.await;
	assert!(
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(&object)
			.body(bytes.to_vec().into())
			.send()
			.await
			.is_err()
	);
	let raw = native.client.get_object().bucket(&native.descriptor.bucket).key(&object).send().await.unwrap();
	assert_eq!(raw.body.collect().await.unwrap().into_bytes().as_ref(), bytes);
	// Advance both independent clocks in this resolver test. A lost response now
	// starts source cooldown; expiring only the Key lease cannot bypass it.
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE source_backpressure p SET epoch=epoch+1,retry_at=clock_timestamp(),next_dispatch_at=clock_timestamp() FROM bucket_source b WHERE b.bucket_id=$1 AND p.source_id=b.source_id",
			&[&bucket],
		)
		.await
		.unwrap();
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &object.as_bytes()],
		)
		.await
		.unwrap();
	let checked=tokio::time::timeout(std::time::Duration::from_secs(10),async{
        loop {let db=fixture.state.pool.get().await.unwrap();let row=db.query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.verification_state='readback_matches_pending')", &[&bucket,&object.as_bytes()]).await.unwrap();if row.get::<_,bool>(0){break}drop(db);tokio::time::sleep(std::time::Duration::from_millis(50)).await;}
    }).await;
	assert!(checked.is_ok(), "T05-RESOLVER: persisted readback evidence is required");
	let original = fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT operation_id FROM object_lease WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &object.as_bytes()],
		)
		.await
		.unwrap()
		.get::<_, Uuid>(0);
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &object.as_bytes()],
		)
		.await
		.unwrap();
	assert!(
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(&object)
			.body(b"later".to_vec().into())
			.send()
			.await
			.is_err(),
		"uncertain old physical request must still block destructive retry"
	);
	let retained = fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT operation_id FROM object_lease WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &object.as_bytes()],
		)
		.await
		.unwrap()
		.get::<_, Uuid>(0);
	assert_eq!(retained, original, "rejected retry must not orphan the original resolver lease");
	native
		.client
		.delete_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap();
	fixture.stop().await;
}
