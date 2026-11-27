use super::{
	control,
	data::{client, own_key, source},
	support::Fixture,
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_recovery_down_source_is_repaired_after_restart_without_reupload() {
	outage(false, false).await;
}

#[tokio::test]
async fn t06_recovery_large_overwrite_is_repaired_after_restart_without_reupload() {
	outage(true, true).await;
}

#[tokio::test]
async fn t06_recovery_large_new_key_is_repaired_with_discovered_complete_condition() {
	outage(true, false).await;
}

async fn outage(large: bool, overwrite: bool) {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (a_id, a) = source(&fixture, bucket, 0).await;
	let (b_id, b) = source(&fixture, bucket, 1).await;
	let keys = own_key(&fixture, bucket, "read_write").await;
	let sdk = super::data::lb_client(&fixture, &keys, bucket);
	let key = format!("t06-{}", Uuid::new_v4());
	let bytes = if large {
		(0..9 * 1048576).map(|i| ((i * 31) ^ (i >> 7) ^ 606) as u8).collect::<Vec<_>>()
	} else {
		b"copy-survives-restart-and-source-outage".to_vec()
	};
	if large {
		for (id, native) in [(a_id, &a), (b_id, &b)] {
			let journal = s3_hydra::sources::journal::Journal::start(fixture.state.pool.clone(), id, 0, 0).await.unwrap();
			let mut probe = s3_hydra::sources::probe::Probe {
				native,
				journal: &journal,
				evidence: Vec::new(),
			};
			let controls = if overwrite { probe.multipart("unused").await } else { probe.matrix().await };
			let clean = probe.cleanup().await;
			controls.unwrap();
			clean.unwrap();
		}
	}
	if overwrite {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(&key)
			.body(b"previous".to_vec().into())
			.send()
			.await
			.unwrap();
		tokio::time::timeout(Duration::from_secs(8),async{loop{
            let n:i64=fixture.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
            if n==2{break;}tokio::time::sleep(Duration::from_millis(20)).await;
        }}).await.unwrap();
	}
	super::tcp("edge-A", false).await;
	let endpoint = url::Url::parse(&a.descriptor.endpoint).unwrap();
	let refusal = tokio::net::TcpStream::connect(("127.0.0.1", endpoint.port().unwrap())).await.unwrap_err();
	assert_eq!(refusal.kind(), std::io::ErrorKind::ConnectionRefused);
	let receipt = sdk.put_object().bucket(bucket.to_string()).key(&key).body(bytes.clone().into()).send().await;
	let definite = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let saved:bool=fixture.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id JOIN object_head h ON h.head_revision_id=o.result_revision_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3 AND m.attempt=0 AND (m.request_phase='rejected' OR ($4 AND m.request_phase='abort_dispatched' AND NOT m.completion_authorized AND m.native_upload_id IS NULL)))", &[&bucket,&key.as_bytes(),&a_id,&large]).await.unwrap().get(0);
            if saved { break; }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await;
	for index in [0, 1] {
		assert_eq!(control("restart", json!({"index":index,"hard":true})).await, 200);
	}
	super::tcp("edge-A", true).await;
	assert!(receipt.is_ok(), "B must ACK while A cannot establish a connection");
	assert!(
		definite.is_ok(),
		"small PUT must have refusal receipt; cancelled Create must have no completion grant"
	);
	let repaired=tokio::time::timeout(Duration::from_secs(12),async{loop{
        let copies:i64=fixture.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'", &[&bucket,&key.as_bytes()]).await.unwrap().get(0);
        if copies==2{break;}tokio::time::sleep(Duration::from_millis(20)).await;
    }}).await;
	let mut exact = true;
	for native in [&a, &b] {
		let raw = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await;
		exact &= match raw {
			Ok(value) => value.body.collect().await.unwrap().into_bytes().as_ref() == bytes,
			Err(_) => false,
		};
		let uploads = native
			.client
			.list_multipart_uploads()
			.bucket(&native.descriptor.bucket)
			.prefix(&key)
			.send()
			.await
			.unwrap();
		assert!(
			!uploads.uploads().iter().any(|u| u.key() == Some(key.as_str())),
			"no own MPU may remain in this controlled refusal scenario"
		);
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	assert!(
		repaired.is_ok() && exact,
		"service must restore exact copy in A using durable job and B, without client upload"
	);
	let revisions: i64 = fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT count(*) FROM object_revision WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(revisions, if overwrite { 2 } else { 1 }, "repair attaches the existing revision");
	fixture.stop().await;
}

#[tokio::test]
async fn t06_recovery_late_receipt_is_attached_by_another_instance_after_ack() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, a) = source(&fixture, bucket, 0).await;
	let (b_id, b) = source(&fixture, bucket, 1).await;
	let keys = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		keys["sensitive"]["accessKeyId"].as_str().unwrap(),
		keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let key = format!("t06-{}", Uuid::new_v4());
	let barrier = format!("late-{key}");
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"barrier","barrier":barrier,"method":"PUT","path":format!("/{}/{key}",b.descriptor.bucket)}})
		)
		.await,
		200
	);
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"ack-before-late-receipt".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(control("barrier/wait", json!({"route":"B","barrier":barrier})).await, 200);
	let mut lock = fixture.state.pool.get().await.unwrap();
	let tx = lock.transaction().await.unwrap();
	tx.query_one("SELECT r.source_id FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.source_id=$3 FOR UPDATE OF r", &[&bucket,&key.as_bytes(),&b_id]).await.unwrap();
	assert_eq!(control("barrier/release", json!({"route":"B","barrier":barrier})).await, 200);
	tokio::time::timeout(Duration::from_secs(8),async {loop {
        let saved:bool=fixture.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3 AND m.request_phase='native_completed')", &[&bucket,&key.as_bytes(),&b_id]).await.unwrap().get(0);
        if saved{break;}tokio::time::sleep(Duration::from_millis(20)).await;
    }}).await.expect("native B receipt is durable before attachment");
	assert_eq!(control("stop", json!({"index":0,"hard":true})).await, 200);
	tx.commit().await.unwrap();
	drop(lock);
	let recovered=tokio::time::timeout(Duration::from_secs(8),async {loop {
        let copies:i64=fixture.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'", &[&bucket,&key.as_bytes()]).await.unwrap().get(0);
        if copies==2{break;}tokio::time::sleep(Duration::from_millis(20)).await;
    }}).await;
	assert_eq!(control("restart", json!({"index":0})).await, 200);
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	assert!(
		recovered.is_ok(),
		"surviving instance must attach B receipt for an already acknowledged operation"
	);
	fixture.stop().await;
}
