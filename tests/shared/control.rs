use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub async fn control(action: &str, body: serde_json::Value) -> u16 {
	let response = control_raw(action, body).await;
	response.split_whitespace().nth(1).unwrap().parse().unwrap()
}

#[allow(dead_code)]
pub async fn control_json(action: &str, body: serde_json::Value) -> serde_json::Value {
	let response = control_raw(action, body).await;
	assert_eq!(response.split_whitespace().nth(1), Some("200"), "owned fixture control failed: {action}");
	serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).expect("bounded control JSON")
}

async fn control_raw(action: &str, body: serde_json::Value) -> String {
	let address = std::env::var("HYDRA_S04_CONTROL").unwrap();
	assert!(address.parse::<std::net::SocketAddr>().unwrap().ip().is_loopback());
	let token = std::env::var("HYDRA_S04_TOKEN").unwrap();
	let mut socket = tokio::net::TcpStream::connect(&address).await.unwrap();
	let body = body.to_string();
	socket.write_all(format!("POST /{action} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
	let mut response = String::new();
	socket.read_to_string(&mut response).await.unwrap();
	response
}

pub async fn tcp(route: &str, enabled: bool) {
	let origin = url::Url::parse(&std::env::var("HYDRA_STATE_TOXIPROXY").unwrap()).unwrap();
	assert_eq!(origin.host_str(), Some("127.0.0.1"));
	assert!(route.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-'));
	let address = format!("127.0.0.1:{}", origin.port().unwrap());
	let body = serde_json::json!({"enabled":enabled}).to_string();
	let mut stream = tokio::net::TcpStream::connect(&address).await.unwrap();
	stream
		.write_all(
			format!(
				"POST /proxies/{route} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
				body.len()
			)
			.as_bytes(),
		)
		.await
		.unwrap();
	let mut result = String::new();
	stream.read_to_string(&mut result).await.unwrap();
	assert!(result.starts_with("HTTP/1.1 200"));
}
