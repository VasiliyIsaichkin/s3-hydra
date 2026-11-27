use crate::{budgets::metric, scenario::Harness};
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::io::AsyncWriteExt;

#[tokio::test]
async fn t10_res_03_h2_streams_cancel_without_memory_leak() {
	let h = Harness::new(2).await;
	let key = "s10-h2-limits";
	h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(key)
		.body(vec![37; 2 * 1048576].into())
		.send()
		.await
		.unwrap();
	h.wait_copies(key, 2).await;
	let input = json!({"runId":h.manifest["runId"],"bucket":h.bucket,"key":key,"access":h.keys["sensitive"]["accessKeyId"],"secret":h.keys["sensitive"]["secretAccessKey"]});
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-h2-limits.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(Duration::from_secs(20), child.wait_with_output()).await.unwrap().unwrap();
	let report: Value = serde_json::from_slice(&output.stdout).unwrap();
	assert!(output.status.success() && report["pass"] == true, "h2 resource control failed");
	let port = h.manifest["ports"]["hydra"][0]["operations"].as_u64().unwrap() as u16;
	tokio::time::timeout(Duration::from_secs(10), async {
		while metric(port, "s3_hydra_body_credit_in_use_bytes").await != 0 || metric(port, "s3_hydra_foreground_inflight_requests").await != 0 {
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	assert!(metric(port, "s3_hydra_body_credit_observed_high_water_bytes").await <= metric(port, "s3_hydra_body_credit_limit_bytes").await);
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-RES-03:h2-streams","pass":true,"client":report,"bodyAndInflightReturned":true}]})
	);
	for (_, native) in &h.sources {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
	}
	h.f.stop().await;
}
