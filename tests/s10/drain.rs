use crate::support::lifecycle::fixture_control::{control, tcp};
use crate::{data, support::Fixture};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

pub(super) async fn status(port: u16, path: &str) -> u16 {
	let Ok(mut socket) = tokio::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).await else {
		return 0;
	};
	if socket
		.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes())
		.await
		.is_err()
	{
		return 0;
	}
	let mut bytes = Vec::new();
	let result = tokio::time::timeout(std::time::Duration::from_secs(1), socket.take(16384).read_to_end(&mut bytes)).await;
	if !matches!(result, Ok(Ok(_))) {
		return 0;
	}
	String::from_utf8_lossy(&bytes)
		.split_whitespace()
		.nth(1)
		.and_then(|v| v.parse().ok())
		.unwrap_or(0)
}

#[tokio::test]
async fn t10_drain_01_keeps_operations_available_until_inflight_finishes() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	data::source(&f, bucket, 0).await;
	data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let manifest: Value = serde_json::from_str(&std::fs::read_to_string(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let port = manifest["ports"]["hydra"][0]["operations"].as_u64().unwrap() as u16;
	let key = format!("s10-drain-{}", Uuid::new_v4());
	let barrier = format!("s10-drain-{}", Uuid::new_v4());
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"barrier","method":"PUT","path":format!("/local-a/{key}"),"barrier":barrier}})
		)
		.await,
		200
	);
	tcp("edge-B", false).await;
	let sdk = data::client(
		f.config.config.listeners.s3,
		keys["sensitive"]["accessKeyId"].as_str().unwrap(),
		keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let request = tokio::spawn(async move {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.body(b"drain-verified-body".to_vec().into())
			.send()
			.await
	});
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
	let stopping = tokio::spawn(async { control("stop", json!({"index":0})).await });
	let draining = tokio::time::timeout(std::time::Duration::from_secs(2), async {
		loop {
			if status(port, "/readyz").await == 503 && status(port, "/livez").await == 200 {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	})
	.await;
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
	let result = request.await.unwrap();
	let stopped = stopping.await.unwrap();
	tcp("edge-B", true).await;
	assert_eq!(control("restart", json!({"index":0})).await, 200);
	assert!(draining.is_ok(), "during drain ready must be503 while live/status remain available");
	assert!(result.is_ok(), "already verified in-flight PUT should finish within grace");
	assert_eq!(stopped, 200);
	f.stop().await;
}

#[tokio::test]
async fn t10_drain_04_pg_outage_does_not_turn_status_cleanup_into_fatal_exit() {
	let f = Fixture::new().await;
	tcp("PG", false).await;
	let stopped = control("stop", json!({"index":0})).await;
	tcp("PG", true).await;
	let restarted = control("restart", json!({"index":0})).await;
	assert_eq!(restarted, 200);
	assert_eq!(stopped, 200, "heartbeat cleanup is best-effort when PG is already unavailable");
	f.stop().await;
}
