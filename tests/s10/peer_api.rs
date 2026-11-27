use crate::{
	scenario::Harness,
	support::{Reply, Session},
};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

pub struct Request<'a> {
	pub method: &'a str,
	pub path: &'a str,
	pub body: Value,
	pub revision: Option<&'a str>,
}

pub async fn call(h: &Harness, owner: usize, session: &Session, request: Request<'_>) -> Reply {
	let port = h.manifest["ports"]["hydra"][owner]["management"].as_u64().unwrap() as u16;
	let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
	let body = if request.body.is_null() { String::new() } else { request.body.to_string() };
	let revision = request.revision.map(|r| format!("If-Match: \"{r}\"\r\n")).unwrap_or_default();
	let text = format!(
		"{} /api/v1{} HTTP/1.1\r\nHost: localhost\r\nOrigin: {}\r\nCookie: {}\r\nX-CSRF-Token: {}\r\nIdempotency-Key: {}\r\n{revision}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
		request.method,
		request.path,
		h.f.state.origin,
		session.cookie,
		session.csrf,
		Uuid::new_v4(),
		body.len()
	);
	socket.write_all(text.as_bytes()).await.unwrap();
	let mut raw = String::new();
	tokio::time::timeout(std::time::Duration::from_secs(10), socket.read_to_string(&mut raw))
		.await
		.unwrap()
		.unwrap();
	let status = raw.split_whitespace().nth(1).unwrap().parse().unwrap();
	let payload = raw.split_once("\r\n\r\n").unwrap().1;
	let body = if payload.is_empty() {
		Value::Null
	} else {
		serde_json::from_str(payload).expect("bounded management JSON")
	};
	Reply { status, body, raw }
}
