use super::{data, support::Fixture};
use serde_json::{Value, json};
use std::process::Stdio;
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

#[tokio::test]
async fn t08_independent_presigned_and_streaming_part_protocol() {
	Box::pin(protocol()).await;
}
async fn protocol() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, native) = data::source(&f, bucket, 0).await;
	let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), source, 0, 0).await.unwrap();
	let mut probe = s3_hydra::sources::probe::Probe {
		native: &native,
		journal: &journal,
		evidence: Vec::new(),
	};
	probe
		.multipart_checksum(&s3_hydra::objects::checksum::Contract::parse("SHA256", None).unwrap())
		.await
		.unwrap();
	probe.cleanup().await.unwrap();
	let key = data::own_key(&f, bucket, "read_write").await;
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let input = json!({"endpoint":format!("https://localhost:{}/",manifest["ports"]["s3Lb"].as_u64().unwrap()),"bucket":bucket,"key":format!("s08-{}",Uuid::new_v4()),"access":key["sensitive"]["accessKeyId"],"secret":key["sensitive"]["secretAccessKey"],"caPath":format!("{}/private/ca.crt",manifest["directory"].as_str().unwrap())});
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/multipart-protocol.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(std::time::Duration::from_secs(180), child.wait_with_output())
		.await
		.unwrap()
		.unwrap();
	let report: Value = serde_json::from_slice(&output.stdout).expect("sanitized multipart protocol report");
	println!("multipart protocol: {}", report["results"]);
	let directory = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
		.join(".local/results")
		.join(manifest["runId"].as_str().unwrap());
	std::fs::write(directory.join("p08-protocol.json"), serde_json::to_vec_pretty(&report).unwrap()).unwrap();
	f.stop().await;
	assert!(
		output.status.success() && report["pass"] == true,
		"independent multipart HTTP controls must pass"
	);
}
