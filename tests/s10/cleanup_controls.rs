use crate::scenario::Harness;
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::io::AsyncWriteExt;

#[tokio::test]
async fn t10_clean_04_down_preserves_and_cleanup_refuses_foreign_resources() {
	let h = Harness::new(2).await;
	let target = h.target(0, "put").await;
	let input = json!({"runId":h.manifest["runId"],"bucket":h.bucket,"key":target.key,"access":h.keys["sensitive"]["accessKeyId"],"secret":h.keys["sensitive"]["secretAccessKey"]});
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-cleanup-controls.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(Duration::from_secs(600), child.wait_with_output()).await.unwrap().unwrap();
	let report: Value = serde_json::from_slice(&output.stdout).expect("sanitized owned cleanup report");
	assert!(
		output.status.success() && report["pass"] == true,
		"owned cleanup controls must refuse every foreign resource before mutation"
	);
	assert_eq!(h.count(&target.key, "object_revision").await, 1);
	assert_eq!(
		h.clients[1]
			.get_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
			.as_ref(),
		b"previous-crash-object"
	);
	h.clients[0].delete_object().bucket(h.bucket.to_string()).key(&target.key).send().await.unwrap();
	h.wait_copies(&target.key, 2).await;
	println!("p10_evidence: {report}");
	let run_id = h.manifest["runId"].as_str().unwrap().to_owned();
	h.f.stop().await;
	// down/up creates a new detached coordinator. Stop that coordinator before
	// Cargo exits: on Windows its inherited handles otherwise keep runner pipes open.
	let status = tokio::time::timeout(
		Duration::from_secs(180),
		tokio::process::Command::new("bun")
			.arg("-e")
			.arg("import{down}from'./tools/lab/resources';import{readManifest}from'./tools/lab/system';await down(await readManifest(process.argv[1]));")
			.arg(run_id)
			.stdin(Stdio::null())
			.stdout(Stdio::null())
			.stderr(Stdio::null())
			.kill_on_drop(true)
			.status(),
	)
	.await
	.unwrap()
	.unwrap();
	assert!(status.success(), "the lifecycle-only target must leave its own run stopped");
}
