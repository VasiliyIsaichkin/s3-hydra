use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json, tcp},
	versioned,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::io::AsyncWriteExt;

async fn recovered(h: &Harness, key: &str) -> u128 {
	let started = std::time::Instant::now();
	tokio::time::timeout(Duration::from_secs(180), async {
		loop {
			let count: i64 = h.f.state.pool.get().await.unwrap().query_one(
				"SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",
				&[&h.bucket, &key.as_bytes()],
			).await.unwrap().get(0);
			if count == 2 { break; }
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	}).await.expect("continuous recovery includes the unchanged durable retry/cooldown schedule");
	started.elapsed().as_millis()
}

async fn oracle(h: &Harness, objects: &[(String, Vec<u8>)]) -> Value {
	let input = json!({"runId":h.manifest["runId"],"bucket":h.bucket,"access":h.keys["sensitive"]["accessKeyId"],"secret":h.keys["sensitive"]["secretAccessKey"],"objects":objects.iter().map(|(key,bytes)|json!({"key":key,"bytes":STANDARD.encode(bytes)})).collect::<Vec<_>>()});
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-m1-http.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(Duration::from_secs(30), child.wait_with_output()).await.unwrap().unwrap();
	let result: Value = serde_json::from_slice(&output.stdout).unwrap();
	assert!(
		output.status.success() && result["status"] == "PASS",
		"independent Bun signer/hash oracle failed"
	);
	result
}

#[tokio::test]
async fn t10_m1_01_continuous_service_union_failure_and_rejoin() {
	let h = Harness::new(0).await;
	let mut objects = vec![
		("32.jpg".to_owned(), vec![37u8; 65536]),
		("archives/original.tar".to_owned(), b"independent-original-archive".to_vec()),
	];
	// Seed the physical originals before their first service inventory. Reusing
	// a completed inventory job would test unsupported manual reinitialization.
	let sources = Box::pin(versioned::unversioned_sources_seeded(&h.f, h.bucket, &objects)).await;
	for (key, _) in &objects {
		h.wait_copies(key, 2).await;
	}
	let union_oracle = oracle(&h, &objects).await;
	let put_key = "new-photo.jpg";
	let one = h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(put_key)
		.metadata("user-field", "new")
		.content_type("image/jpeg")
		.body(vec![91; 65536].into())
		.send();
	let two = h.clients[1]
		.put_object()
		.bucket(h.bucket.to_string())
		.key("parallel-photo.jpg")
		.body(vec![81; 262144].into())
		.send();
	let (one, two) = tokio::join!(one, two);
	let first = one.unwrap();
	two.unwrap();
	for key in [put_key, "parallel-photo.jpg"] {
		h.wait_copies(key, 2).await;
	}
	h.clients[1].head_object().bucket(h.bucket.to_string()).key(put_key).send().await.unwrap();
	let list = h.clients[0].list_objects_v2().bucket(h.bucket.to_string()).send().await.unwrap();
	assert_eq!(list.contents().len(), 4);
	h.clients[1]
		.copy_object()
		.bucket(h.bucket.to_string())
		.key("copied-photo.jpg")
		.copy_source(format!("{}/{put_key}", h.bucket))
		.send()
		.await
		.unwrap();
	h.wait_copies("copied-photo.jpg", 2).await;
	tcp("edge-A", false).await;
	h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key("during-outage.jpg")
		.body(vec![61; 65536].into())
		.send()
		.await
		.unwrap();
	objects.push(("during-outage.jpg".to_owned(), vec![61; 65536]));
	let outage_oracle = oracle(&h, &objects).await;
	assert_eq!(control("restart", json!({"index":0,"hard":true})).await, 200);
	tcp("edge-A", true).await;
	let put_recovery_ms = recovered(&h, "during-outage.jpg").await;
	let bad = h.clients[1]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(put_key)
		.if_match("\"not-the-etag\"")
		.body(b"must-not-replace".to_vec().into())
		.send()
		.await
		.unwrap_err();
	assert_eq!(bad.code(), Some("PreconditionFailed"));
	h.clients[1]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(put_key)
		.if_match(first.e_tag().unwrap())
		.metadata("user-field", "overwritten")
		.content_type("image/jpeg")
		.body(vec![101; 262144].into())
		.send()
		.await
		.unwrap();
	recovered(&h, put_key).await;
	for (_, native) in &sources {
		let got = native.client.get_object().bucket(&native.descriptor.bucket).key(put_key).send().await.unwrap();
		assert_eq!(got.content_type(), Some("image/jpeg"));
		assert_eq!(got.metadata().unwrap().get("user-field").map(String::as_str), Some("overwritten"));
		assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), vec![101; 262144]);
		for (key, bytes) in &objects {
			assert_eq!(
				native
					.client
					.get_object()
					.bucket(&native.descriptor.bucket)
					.key(key)
					.send()
					.await
					.unwrap()
					.body
					.collect()
					.await
					.unwrap()
					.into_bytes()
					.as_ref(),
				bytes
			);
		}
	}
	tcp("edge-B", false).await;
	h.clients[0].delete_object().bucket(h.bucket.to_string()).key(put_key).send().await.unwrap();
	assert_eq!(control("restart", json!({"index":1,"hard":true})).await, 200);
	tcp("edge-B", true).await;
	let delete_recovery_ms = recovered(&h, put_key).await;
	assert_eq!(
		h.clients[0]
			.get_object()
			.bucket(h.bucket.to_string())
			.key(put_key)
			.send()
			.await
			.unwrap_err()
			.code(),
		Some("NoSuchKey")
	);
	for (_, native) in &sources {
		assert_eq!(
			native
				.client
				.get_object()
				.bucket(&native.descriptor.bucket)
				.key(put_key)
				.send()
				.await
				.unwrap_err()
				.code(),
			Some("NoSuchKey")
		);
		assert!(
			native
				.client
				.list_multipart_uploads()
				.bucket(&native.descriptor.bucket)
				.send()
				.await
				.unwrap()
				.uploads()
				.is_empty()
		);
	}
	let tombstone:Value=h.f.state.pool.get().await.unwrap().query_one("SELECT jsonb_build_object('state',h.state,'revision',h.head_revision_id,'revisions',(SELECT count(*) FROM object_revision r WHERE r.bucket_id=h.bucket_id AND r.key_bytes=h.key_bytes),'pendingJobs',(SELECT count(*) FROM repair_job j WHERE j.revision_id=h.head_revision_id AND j.state<>'complete')) FROM object_head h WHERE bucket_id=$1 AND key_bytes=$2",&[&h.bucket,&put_key.as_bytes()]).await.unwrap().get(0);
	assert_eq!(tombstone["state"], "deleted");
	assert_eq!(tombstone["revisions"], 3);
	assert_eq!(tombstone["pendingJobs"], 0);
	let native_stats = control_json("stats", json!({"route":"A"})).await;
	versioned::cleanup(&sources).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-M1-01:continuous-service-demo","pass":true,"unionOracle":union_oracle,"outageOracle":outage_oracle,"tombstone":tombstone,"nativeStats":native_stats,"syncActor":"service","putRecoveryMs":put_recovery_ms,"deleteRecoveryMs":delete_recovery_ms}]})
	);
	h.f.stop().await;
}
