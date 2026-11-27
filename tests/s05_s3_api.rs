#![deny(unsafe_code)]

use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;

#[path = "s05/auth.rs"]
mod auth;
#[path = "s05/catalog.rs"]
mod catalog;
#[path = "s05/mutations.rs"]
mod mutations;
#[path = "s05/protocol.rs"]
mod protocol;
#[path = "s05/publish.rs"]
mod publish;
#[path = "s05/read.rs"]
mod read;
#[path = "s05/recovery.rs"]
mod recovery;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;

/// The actual process launched by the owned lab runner must enforce S3 auth.
/// This catches an unbound listener as well as an accidentally anonymous service.
#[tokio::test]
async fn t05_auth_actual_binary_denies_unsigned_request() {
	let path = std::env::var("HYDRA_STATE_TEST_CONFIG").expect("owned local lab config required");
	let source = std::fs::read_to_string(path).unwrap();
	let config = s3_hydra::runtime::config::Config::parse(&source).unwrap();
	let mut operations = tokio::net::TcpStream::connect(config.listeners.operations).await.unwrap();
	operations
		.write_all(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
		.await
		.unwrap();
	let mut ready = String::new();
	operations.read_to_string(&mut ready).await.unwrap();
	assert!(ready.starts_with("HTTP/1.1 200"), "P05 ingress readiness must report its implemented state");
	assert!(ready.contains("\"s3Ready\":true"));
	let address = config.listeners.s3;
	assert!(address.ip().is_loopback(), "local fixture only");
	let connection = tokio::net::TcpStream::connect(address).await;
	assert!(connection.is_ok(), "T05-AUTH: application S3 listener must be bound");
	let mut connection = connection.unwrap();
	connection
		.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
		.await
		.unwrap();
	let mut response = Vec::new();
	tokio::time::timeout(std::time::Duration::from_secs(5), connection.read_to_end(&mut response))
		.await
		.unwrap()
		.unwrap();
	let response = String::from_utf8(response).unwrap();
	assert!(response.starts_with("HTTP/1.1 403"), "unsigned S3 request must be forbidden");
	assert!(response.contains("AccessDenied"), "S3 XML auth error required");
}
