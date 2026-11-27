use crate::{data, support::Fixture};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

#[tokio::test]
async fn t10_lb_02_exact_signed_targets() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, native) = data::source(&f, bucket, 0).await;
	data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let prefix = format!("s10-key-{}", Uuid::new_v4());
	let mut rejected = Vec::new();
	for (label, suffix) in [
		("unicode", "я-фото"),
		("space", "a b"),
		("percent", "%2F"),
		("plus", "a+b"),
		("nested", "dir/leaf"),
		("dot-segments", "raw/../leaf"),
		("fake-marker", "marker"),
	] {
		let key = format!("{prefix}-native-{suffix}");
		let result = native
			.client
			.put_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.body(b"native-key-control".to_vec().into())
			.send()
			.await;
		match result {
			Ok(_) => {
				native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
			}
			Err(error) => {
				assert!(
					matches!(error.code(), Some("XMinioInvalidObjectName" | "XMinioInvalidResourceName")),
					"unexpected native control failure"
				);
				rejected.push(label);
			}
		}
	}
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-key-controls.ts")
		.current_dir(env!("CARGO_MANIFEST_DIR"))
		.stdin(std::process::Stdio::piped())
		.stdout(std::process::Stdio::piped())
		.stderr(std::process::Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	let input = json!({"runId":manifest["runId"],"bucket":bucket,"prefix":prefix,"access":keys["sensitive"]["accessKeyId"],"secret":keys["sensitive"]["secretAccessKey"],"rejected":rejected});
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(std::time::Duration::from_secs(180), child.wait_with_output())
		.await
		.unwrap()
		.unwrap();
	assert!(
		output.status.success(),
		"independent exact target controls: {}",
		String::from_utf8_lossy(&output.stderr)
	);
	let report: Value = serde_json::from_slice(&output.stdout).unwrap();
	assert_eq!(report["variants"].as_array().unwrap().len(), 14);
	for variant in report["variants"].as_array().unwrap() {
		if variant["state"] == "native_unsupported" {
			let key = variant["key"].as_str().unwrap();
			let row = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_opt(
					"SELECT key_bytes FROM operation WHERE bucket_id=$1 AND key_bytes=$2 LIMIT 1",
					&[&bucket, &key.as_bytes()],
				)
				.await
				.unwrap();
			assert!(row.is_some(), "exact Key reached the durable journal after valid authentication");
		}
	}
	println!("p10_evidence: {report}");
	f.stop().await;
}
