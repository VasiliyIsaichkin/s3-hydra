use super::{auth::own_key, publish::source, support::Fixture};
use serde_json::{Value, json};
use std::process::Stdio;
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

#[tokio::test]
async fn t05_protocol_independent_signatures_and_streams() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE virtual_bucket SET inventory_complete=true WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	let key = own_key(&fixture, bucket, "read_write").await;
	let manifest: Value = serde_json::from_str(&std::fs::read_to_string(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let input = json!({"endpoint":format!("https://localhost:{}/",manifest["ports"]["s3Lb"].as_u64().unwrap()),"caPath":format!("{}/private/ca.crt",manifest["directory"].as_str().unwrap()),"bucket":bucket,"key":format!("s05-{}",Uuid::new_v4()),"access":key["sensitive"]["accessKeyId"],"secret":key["sensitive"]["secretAccessKey"],"control":format!("http://{}",std::env::var("HYDRA_S04_CONTROL").unwrap()),"controlToken":std::env::var("HYDRA_S04_TOKEN").unwrap(),"nativeBucket":native.descriptor.bucket});
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/protocol.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(std::time::Duration::from_secs(90), child.wait_with_output())
		.await
		.unwrap()
		.unwrap();
	let report: Value = serde_json::from_slice(&output.stdout).expect("sanitized protocol report");
	for key in report["ownedKeys"].as_array().unwrap() {
		native
			.client
			.delete_object()
			.bucket(&native.descriptor.bucket)
			.key(key.as_str().unwrap())
			.send()
			.await
			.unwrap();
	}
	println!("protocol results: {}", report["results"]);
	assert!(output.status.success(), "T05-PROTOCOL: every independent protocol probe must pass");
	fixture.stop().await;
}
