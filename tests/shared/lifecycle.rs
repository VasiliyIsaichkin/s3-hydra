use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Destructive schema reset belongs to the disposable data runner only.
pub async fn control(action: &str) {
	if std::env::var("HYDRA_DATA_OWNED_RESET").as_deref() != Ok("1") {
		return;
	}

	let path = std::fs::canonicalize(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap();
	let root = std::fs::canonicalize(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(".local/lab")).unwrap();
	assert!(
		path.starts_with(root) && path.file_name().unwrap() == "manifest.json",
		"owned manifest required"
	);
	let manifest: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
	let run = uuid::Uuid::parse_str(manifest["runId"].as_str().unwrap()).unwrap().to_string();
	assert_eq!(path.parent().unwrap().file_name().unwrap().to_str(), Some(run.as_str()));
	let address: std::net::SocketAddr = std::env::var("HYDRA_S04_CONTROL").unwrap().parse().unwrap();
	assert_eq!(address.ip(), std::net::Ipv4Addr::LOCALHOST);
	assert_eq!(Some(u64::from(address.port())), manifest["ports"]["control"].as_u64());
	let count = manifest["ports"]["hydra"].as_array().unwrap().len();
	assert!((1..=4).contains(&count));
	let token = std::env::var("HYDRA_S04_TOKEN").unwrap();

	if action == "stop" {
		for route in ["A", "B"] {
			request(address, &token, "fault/clear", json!({"route":route})).await;
		}
	}
	for index in 0..count {
		request(address, &token, action, json!({"index":index})).await;
	}
}

async fn request(address: std::net::SocketAddr, token: &str, action: &str, body: Value) {
	let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
	let body = body.to_string();
	stream.write_all(format!("POST /{action} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
	let mut result = String::new();
	tokio::time::timeout(std::time::Duration::from_secs(30), stream.take(16384).read_to_string(&mut result))
		.await
		.unwrap()
		.unwrap();
	assert!(result.starts_with("HTTP/1.1 200"), "owned process lifecycle failed");
}
#[path = "control.rs"]
#[allow(dead_code)]
pub(crate) mod fixture_control;

pub async fn reset_policy_fixture() {
	if std::env::var_os("HYDRA_DATA_TEST_MANIFEST").is_some() {
		for route in ["A", "B"] {
			assert_eq!(
				fixture_control::control("policy-fixture", serde_json::json!({"route":route,"enabled":false})).await,
				200
			);
			assert_eq!(
				fixture_control::control("metadata-fixture", serde_json::json!({"route":route,"metadata":null})).await,
				200
			);
		}
	}
}
