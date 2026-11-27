use super::support::Fixture;
use s3_hydra::sources::{Descriptor, Native, journal::Journal, probe::Probe};
use secrecy::SecretString;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;
pub async fn control(action: &str, body: Value) -> Value {
	let addr = std::env::var("HYDRA_S04_CONTROL").unwrap();
	let token = std::env::var("HYDRA_S04_TOKEN").unwrap();
	let mut stream = tokio::net::TcpStream::connect(&addr).await.unwrap();
	let body = body.to_string();
	stream.write_all(format!("POST /{action} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
	let mut response = String::new();
	stream.read_to_string(&mut response).await.unwrap();
	assert!(response.starts_with("HTTP/1.1 200"));
	serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}
pub async fn controls(f: &Fixture, source: Uuid) {
	let trust = &f.config.config.sources.tls_trust_profiles[0];
	let d = Descriptor {
		endpoint: trust.endpoint_origin.clone(),
		bucket: "local-a".into(),
		region: "local".into(),
		path_style: true,
	};
	let native = Native::new(
		&d,
		"synthetic-s04",
		SecretString::from("synthetic-secret"),
		Some(&std::fs::read(&trust.ca_cert_path).unwrap()),
	)
	.unwrap();
	let journal = Journal::start(f.state.pool.clone(), source, 0, 0).await.unwrap();
	let mut probe = Probe {
		native: &native,
		journal: &journal,
		evidence: vec![],
	};
	if let Err(e) = probe.io_matrix().await {
		println!("LOCAL matrix evidence {}", json!(probe.evidence));
		panic!("local matrix {e}");
	}
	// Test fixture ownership is explicit. Production safety remains fail-closed above.
	let key = journal.key().await.unwrap();
	probe.put(&key, b"A".to_vec(), None, false).await.unwrap();
	let head = native.client.head_object().bucket(&d.bucket).key(&key).send().await.unwrap();
	let etag = head.e_tag().unwrap();
	let negative = probe.put(&key, b"B".to_vec(), Some("\"not-matching\""), false).await;
	assert!(negative.is_err());
	assert_eq!(probe.get(&key, None).await.unwrap().0, b"A");
	control(
		"fault",
		json!({"route":"A","fault":{"kind":"ignored-condition","method":"PUT","path":format!("/local-a/{key}")}}),
	)
	.await;
	probe.put(&key, b"B".to_vec(), Some("\"not-matching\""), false).await.unwrap();
	assert_eq!(
		probe.get(&key, None).await.unwrap().0,
		b"B",
		"negative-control oracle catches ignored condition"
	);
	probe.put(&key, b"A".to_vec(), None, false).await.unwrap();
	probe.put(&key, b"C".to_vec(), Some(etag), false).await.unwrap();
	assert_eq!(probe.get(&key, None).await.unwrap().0, b"C", "ABA confirms ETag is not revision fencing");
	let stale_key = journal.key().await.unwrap();
	let before = native.client.list_objects_v2().bucket(&d.bucket).send().await.unwrap();
	assert!(before.contents().iter().all(|o| o.key() != Some(&stale_key)));
	probe.put(&stale_key, b"new".to_vec(), None, false).await.unwrap();
	control("fault", json!({"route":"A","fault":{"kind":"stale-list","method":"GET"}})).await;
	let stale = native.client.list_objects_v2().bucket(&d.bucket).send().await.unwrap();
	assert!(stale.contents().iter().all(|o| o.key() != Some(&stale_key)));
	assert_eq!(probe.get(&stale_key, None).await.unwrap().0, b"new", "stale LIST cannot prove native absence");
	let foreign = format!("{key}-foreign");
	native
		.client
		.put_object()
		.bucket(&d.bucket)
		.key(&foreign)
		.body(aws_sdk_s3::primitives::ByteStream::from_static(b"foreign"))
		.send()
		.await
		.unwrap();
	let fresh = journal.key().await.unwrap();
	let call = Uuid::new_v4().to_string();
	let intent = journal.intent(&fresh, "LostReplyPut").await.unwrap();
	control(
		"fault",
		json!({"route":"A","fault":{"kind":"lost-response-after-commit","method":"PUT","path":format!("/local-a/{fresh}")}}),
	)
	.await;
	let label = call.clone();
	let lost = native
		.client
		.put_object()
		.bucket(&d.bucket)
		.key(&fresh)
		.body(aws_sdk_s3::primitives::ByteStream::from_static(b"committed"))
		.customize()
		.mutate_request(move |r| {
			r.headers_mut().insert("x-hydra-lab-call", label.clone());
		})
		.send()
		.await;
	assert!(lost.is_err());
	journal.result(intent, None, None, false).await.unwrap();
	assert_eq!(probe.get(&fresh, None).await.unwrap().0, b"committed");
	let events = control("events", json!({"route":"A"})).await;
	for kind in ["request_received", "backend_request_forwarded", "backend_committed_reply_lost"] {
		assert_eq!(
			events.as_array().unwrap().iter().filter(|v| v["callId"] == call && v["event"] == kind).count(),
			1,
			"SDK one dispatch/commit, no hidden retry"
		);
	}
	// Destroy only the local journal access seam. The native data oracle must stay unchanged.
	let invalid = Journal {
		pool: f.state.pool.clone(),
		run: Uuid::new_v4(),
		source,
		config: 0,
		credential: 0,
	};
	let blocked = Probe {
		native: &native,
		journal: &invalid,
		evidence: vec![],
	};
	assert!(blocked.put(&fresh, b"must-not-write".to_vec(), None, false).await.is_err());
	assert_eq!(probe.get(&fresh, None).await.unwrap().0, b"committed");
	// Resume using a new Probe instance and the same durable run.
	drop(probe);
	let mut resumed = Probe {
		native: &native,
		journal: &journal,
		evidence: vec![],
	};
	resumed.cleanup().await.unwrap();
	resumed.cleanup().await.unwrap();
	assert_eq!(
		resumed.get(&foreign, None).await.unwrap().0,
		b"foreign",
		"cleanup exact-key guard must not delete similar prefix"
	);
	native.client.delete_object().bucket(&d.bucket).key(&foreign).send().await.unwrap();
	assert!(resumed.get(&key, None).await.is_err());
	assert!(resumed.get(&fresh, None).await.is_err());
}
