use crate::support::Fixture;
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
async fn t10_lb_05_duplicate_identity_is_rejected_before_serving() {
	let f = Fixture::new().await;
	let manifest_path = std::path::PathBuf::from(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap());
	let manifest: Value = serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
	let dir = manifest_path.parent().unwrap();
	let original = dir.join("hydra-0.json");
	let mut config: Value = serde_json::from_slice(&std::fs::read(&original).unwrap()).unwrap();
	let mut held = Vec::new();
	for name in ["s3", "management", "peer", "operations"] {
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		config["listeners"][name] = Value::String(listener.local_addr().unwrap().to_string());
		held.push(listener);
	}
	let file = dir.join(format!("duplicate-{}.json", Uuid::new_v4()));
	std::fs::write(&file, config.to_string()).unwrap();
	drop(held);
	let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_s3-hydra"))
		.args(["serve", "--config"])
		.arg(&file)
		.arg("--lab-stdin-shutdown")
		.stdin(std::process::Stdio::piped())
		.stdout(std::process::Stdio::piped())
		.stderr(std::process::Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	let result = tokio::time::timeout(std::time::Duration::from_secs(3), child.wait_with_output()).await;
	std::fs::remove_file(file).unwrap();
	assert!(result.is_ok(), "duplicate instance must exit before opening listeners");
	let result = result.unwrap().unwrap();
	assert!(!result.status.success(), "duplicate instance cannot serve");
	let raw = String::from_utf8_lossy(&result.stdout);
	assert!(!raw.contains("operations_listening"));
	let count: i64 = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT count(*) FROM instance_runtime WHERE heartbeat_until>clock_timestamp()", &[])
		.await
		.unwrap()
		.get(0);
	assert_eq!(count, 2, "only the two owned serving processes register");
	let old = manifest["processes"].as_array().unwrap().iter().find(|p| p["name"] == "hydra-0").unwrap()["instanceId"].clone();
	assert_eq!(
		crate::support::lifecycle::fixture_control::control("restart", json!({"index":0,"hard":true})).await,
		200
	);
	let after: Value = serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
	let new = after["processes"].as_array().unwrap().iter().find(|p| p["name"] == "hydra-0").unwrap()["instanceId"].clone();
	assert_ne!(old, new);
	assert_eq!(after["siteId"], manifest["siteId"]);
	assert_eq!(after["installationId"], manifest["installationId"]);
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-LB-05:duplicate-id","pass":true,"registered":count},{"id":"T10-LB-05:restart-identity","pass":true,"oldInstance":old,"newInstance":new,"siteUnchanged":true,"installationUnchanged":true}]})
	);
	f.stop().await;
}
