use crate::{data, scenario::Harness};
use futures_util::poll;
use s3_hydra::objects::ObjectService;
use serde_json::{Value, json};
use std::{process::Stdio, sync::Arc, time::Duration};
use tokio::io::AsyncWriteExt;

pub async fn batch_immediate(h: &Harness, s: Arc<ObjectService>, key: &str) {
	let before = h.count(key, "operation").await;
	let input = s3s::dto::DeleteObjectsInput::builder()
		.bucket(h.bucket.to_string())
		.delete(s3s::dto::Delete {
			objects: [None, Some("null".to_owned())]
				.into_iter()
				.map(|version_id| s3s::dto::ObjectIdentifier {
					key: key.into(),
					version_id,
					..Default::default()
				})
				.collect(),
			quiet: None,
		})
		.build()
		.unwrap();
	let req = s3s::S3Request {
		input,
		method: hyper::Method::POST,
		uri: hyper::Uri::from_static("/"),
		headers: Default::default(),
		extensions: Default::default(),
		credentials: Some(s3s::auth::Credentials {
			access_key: h.keys["sensitive"]["accessKeyId"].as_str().unwrap().to_owned(),
			secret_key: s3s::auth::SecretKey::from(h.keys["sensitive"]["secretAccessKey"].as_str().unwrap().to_owned()),
		}),
		region: None,
		service: None,
		trailing_headers: None,
	};
	let response = tokio::time::timeout(Duration::from_secs(1), s3_hydra::objects::delete::batch(s.clone(), req))
		.await
		.expect("batch ordinary/null items must not each enter the five-second metadata queue")
		.unwrap();
	let errors = response.errors.unwrap();
	assert_eq!(errors.len(), 2);
	assert!(errors.iter().all(|e| e.code.as_deref() == Some("SlowDown")));
	assert_eq!(s.queued_requests(), 0);
	assert_eq!(h.count(key, "operation").await, before);
}

async fn signed(h: &Harness, keys: &Value, method: &str, key: &str, copy_source: Option<&str>) -> s3s::HttpRequest {
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-queue-sign.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	let input = json!({"method":method,"bucket":h.bucket,"key":key,"accessKey":keys["sensitive"]["accessKeyId"],"secretKey":keys["sensitive"]["secretAccessKey"],"region":h.f.config.config.frontend.region,"copySource":copy_source});
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = child.wait_with_output().await.unwrap();
	assert!(output.status.success());
	let headers: std::collections::BTreeMap<String, String> = serde_json::from_slice(&output.stdout).unwrap();
	let mut req = hyper::Request::builder().method(method).uri(format!("/{}/{key}", h.bucket));
	for (k, v) in headers {
		req = req.header(k, v);
	}
	req.body(s3s::Body::empty()).unwrap()
}

pub async fn revoke(h: &Harness, s: Arc<ObjectService>) {
	for method in ["PUT", "DELETE"] {
		let keys = data::own_key(&h.f, h.bucket, "read_write").await;
		let key = format!("s10-queue-{}", method.to_lowercase());
		let original = s.memory.available_permits();
		let held = s.requests.clone().try_acquire_many_owned(s.requests.available_permits() as u32).unwrap();
		let req = signed(h, &keys, method, &key, None).await;
		let api = s3_hydra::s3::service(s.clone());
		let mut pending = Box::pin(api.call(req));
		tokio::time::timeout(Duration::from_secs(3), async {
			loop {
				assert!(poll!(&mut pending).is_pending(), "valid signed operation must reach the queue");
				if s.queued_requests() == 1 {
					break;
				}
				tokio::task::yield_now().await;
			}
		})
		.await
		.unwrap();
		assert_eq!(h.count(&key, "operation").await, 0);
		assert_eq!(s.memory.available_permits(), original);
		let admin = h.f.login().await;
		let path = format!("/keys/{}", keys["key"]["id"].as_str().unwrap());
		let current = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
		assert_eq!(
			h.f.call("DELETE", &path, json!({}), &admin, current.body["revision"].as_str(), None)
				.await
				.status,
			204
		);
		drop(held);
		let response = tokio::time::timeout(Duration::from_secs(5), pending).await.unwrap().unwrap();
		assert!(matches!(response.status().as_u16(), 403 | 503), "revoked queued operation must not ACK");
		assert_eq!(s.queued_requests(), 0);
		assert_eq!(s.memory.available_permits(), original);
		assert_eq!(h.count(&key, "object_revision").await, 0);
		let dispatched:i64=h.f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.request_phase IN ('publish_dispatched','native_completed','completed')",&[&h.bucket,&key.as_bytes()]).await.unwrap().get(0);
		assert_eq!(dispatched, 0, "revocation after auth/queue must prevent native dispatch");
	}
}

pub async fn copy_no_wait(h: &Harness, s: Arc<ObjectService>, source: &str) {
	let slots = s.requests.available_permits();
	let memory = s.memory.available_permits();
	assert!(slots > 1);
	let held = s.requests.clone().try_acquire_many_owned((slots - 1) as u32).unwrap();
	let from = format!("/{}/{source}", h.bucket);
	let request = signed(h, &h.keys, "PUT", "s10-queue-copy", Some(&from)).await;
	let api = s3_hydra::s3::service(s.clone());
	let response = tokio::time::timeout(Duration::from_secs(2), api.call(request))
		.await
		.expect("Copy must not queue while holding its source read reservation")
		.unwrap();
	assert_eq!(response.status().as_u16(), 503);
	assert_eq!(s.queued_requests(), 0);
	assert_eq!(s.requests.available_permits(), 1);
	assert_eq!(s.memory.available_permits(), memory, "failed Copy must release the source body credits");
	assert_eq!(h.count("s10-queue-copy", "operation").await, 0);
	drop(held);
}
