use crate::support::Fixture;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(crate) async fn metric(port: u16, name: &str) -> usize {
	let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
	socket
		.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
		.await
		.unwrap();
	let mut text = String::new();
	tokio::time::timeout(Duration::from_secs(1), socket.read_to_string(&mut text))
		.await
		.unwrap()
		.unwrap();
	text.lines().find_map(|l| l.strip_prefix(&format!("{name} "))).unwrap().trim().parse().unwrap()
}

#[tokio::test]
async fn t10_res_03_idle_sockets_and_headers() {
	let f = Fixture::new().await;
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let mut evidence = Vec::new();
	for owner in 0..2 {
		let port = manifest["ports"]["hydra"][owner]["s3"].as_u64().unwrap() as u16;
		let ops = manifest["ports"]["hydra"][owner]["operations"].as_u64().unwrap() as u16;
		let limit = metric(ops, "s3_hydra_connection_limit").await;
		let mut sockets = Vec::new();
		let start = Instant::now();
		for _ in 0..limit {
			let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
			socket.write_all(b"GET / HTTP/1.1\r\nHost: local").await.unwrap();
			sockets.push(socket);
		}
		tokio::time::timeout(Duration::from_secs(2), async {
			while metric(ops, "s3_hydra_open_connections").await != limit {
				tokio::task::yield_now().await;
			}
		})
		.await
		.unwrap();
		let mut extra = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
		let closed = tokio::time::timeout(Duration::from_secs(1), extra.read_u8()).await;
		assert!(matches!(closed, Ok(Err(_))), "excess socket must close without auth/PG/body admission");
		assert_eq!(super::drain::status(ops, "/livez").await, 200);
		assert_eq!(metric(ops, "s3_hydra_body_credit_in_use_bytes").await, 0);
		tokio::time::timeout(Duration::from_secs(7), async {
			while metric(ops, "s3_hydra_open_connections").await != 0 {
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.expect("incomplete headers must expire rather than retaining sockets forever");
		assert!(start.elapsed() < Duration::from_secs(8));
		evidence.push(json!({"owner":owner,"limit":limit,"peak":limit,"remaining":0,"elapsedMs":start.elapsed().as_millis()}));
	}
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-RES-03:idle-sockets","pass":true,"measurements":evidence},{"id":"T10-RES-03:headers","pass":true,"measurements":evidence}]})
	);
	f.stop().await;
}
