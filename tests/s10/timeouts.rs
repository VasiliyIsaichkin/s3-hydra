use crate::{hard_budgets::service, scenario::Harness, support::lifecycle::fixture_control::control};
use futures_util::StreamExt;
use s3_hydra::objects::get;
use serde_json::{Value, json};
use std::{
	process::Stdio,
	time::{Duration, Instant},
};
use tokio::io::AsyncWriteExt;

#[tokio::test]
async fn t10_res_02_native_read_idle_timeout_returns_credits() {
	let h = Harness::new(1).await;
	let key = "s10-read-timeout";
	h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(key)
		.body(vec![37; 2 * 1048576].into())
		.send()
		.await
		.unwrap();
	let s = service(&h).await;
	let plan = get::plan(&s, h.bucket, key, None).await.unwrap();
	let (memory, slots) = (s.memory.available_permits(), s.requests.available_permits());
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"response-body-barrier","method":"GET","path":format!("/local-a/{key}"),"afterBytes":65536,"barrier":"read-timeout"}})
		)
		.await,
		200
	);
	let mut body = get::open(s.clone(), &plan, false).await.unwrap().unwrap();
	let start = Instant::now();
	let mut received = 0;
	loop {
		match tokio::time::timeout(Duration::from_secs(8), body.next()).await.unwrap() {
			Some(Ok(chunk)) => {
				assert!(chunk.iter().all(|b| *b == 37));
				received += chunk.len();
			}
			Some(Err(_)) => break,
			None => panic!("truncation must not be a successful EOF"),
		}
	}
	assert!(received > 0 && received <= 65536, "the final native frame may be withheld until verified EOF");
	assert!(start.elapsed() >= Duration::from_secs(5));
	drop(body);
	assert_eq!(s.memory.available_permits(), memory);
	assert_eq!(s.requests.available_permits(), slots);
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	h.sources[0].1.client.delete_object().bucket("local-a").key(key).send().await.unwrap();
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-RES-02:read-timeout","pass":true,"receivedBytes":received,"detectableTruncation":true,"elapsedMs":start.elapsed().as_millis(),"allCreditsReturned":true}]})
	);
	h.f.stop().await;
}

#[tokio::test]
async fn t10_res_02_incomplete_upload_times_out_without_publication() {
	let h = Harness::new(2).await;
	let key = format!("s10-write-timeout-{}", uuid::Uuid::new_v4());
	for (_, native) in &h.sources {
		native
			.client
			.put_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.body(b"previous".to_vec().into())
			.send()
			.await
			.unwrap();
	}
	let input = json!({"runId":h.manifest["runId"],"bucket":h.bucket,"key":key,"access":h.keys["sensitive"]["accessKeyId"],"secret":h.keys["sensitive"]["secretAccessKey"]});
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-timeout-upload.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(Duration::from_secs(20), child.wait_with_output()).await.unwrap().unwrap();
	let report: Value = serde_json::from_slice(&output.stdout).unwrap();
	assert!(output.status.success() && report["pass"] == true, "write timeout control failed");
	for (_, native) in &h.sources {
		let got = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
		assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), b"previous");
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-RES-02:write-timeout","pass":true,"client":report,"previousObjectIntact":true}]})
	);
	h.f.stop().await;
}
