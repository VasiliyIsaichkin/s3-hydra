use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};

#[tokio::test]
async fn t10_pg_06_declared_loss_blocks_cached_io_and_reveal() {
	let h = Harness::new(2).await;
	let target = h.target(0, "put").await;
	let admin = h.f.login().await;
	let credential: uuid::Uuid =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT credential_id FROM source_connection WHERE id=$1", &[&h.sources[0].0])
			.await
			.unwrap()
			.get(0);
	let path = format!("/credentials/{credential}");
	let current = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
	let positive =
		h.f.call(
			"POST",
			&format!("{path}/reveal"),
			json!({"reason":"owned recovery positive control"}),
			&admin,
			current.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(positive.status, 200);
	for client in &h.clients {
		client
			.get_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap();
		client.head_object().bucket(h.bucket.to_string()).key(&target.key).send().await.unwrap();
	}
	for (route, bucket) in [("A", "local-a"), ("B", "local-b")] {
		assert_eq!(
			control(
				"fault",
				json!({"route":route,"fault":{"kind":"delay","delayMs":0,"method":"GET","path":format!("/{bucket}/{}",target.key)}})
			)
			.await,
			200
		);
	}
	h.f.owner
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE database_recovery SET epoch=1,recovery_required=true,reason='external_history_loss' WHERE singleton",
			&[],
		)
		.await
		.expect("forward migration must provide a durable history-loss gate");
	for (owner, client) in h.clients.iter().enumerate() {
		let get = client.get_object().bucket(h.bucket.to_string()).key(&target.key).send().await.unwrap_err();
		assert_eq!(get.code(), Some("ServiceUnavailable"));
		let head = client.head_object().bucket(h.bucket.to_string()).key(&target.key).send().await.unwrap_err();
		assert_eq!(head.raw_response().unwrap().status().as_u16(), 503);
		let put = client
			.put_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.body(b"forbidden-after-loss".to_vec().into())
			.send()
			.await
			.unwrap_err();
		assert_eq!(put.code(), Some("ServiceUnavailable"));
		let del = client.delete_object().bucket(h.bucket.to_string()).key(&target.key).send().await.unwrap_err();
		assert_eq!(del.code(), Some("ServiceUnavailable"));
		let port = h.manifest["ports"]["hydra"][owner]["operations"].as_u64().unwrap() as u16;
		assert_eq!(super::drain::status(port, "/livez").await, 200);
		assert_eq!(super::drain::status(port, "/readyz").await, 503);
	}
	let reveal =
		h.f.call(
			"POST",
			&format!("{path}/reveal"),
			json!({"reason":"must remain blocked"}),
			&admin,
			current.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(reveal.status, 503);
	assert!(!reveal.raw.contains("secretAccessKey"));
	let safe = h.f.call("GET", "/settings", Value::Null, &admin, None, None).await;
	assert_eq!(safe.status, 200);
	assert!(!safe.raw.contains("secretAccessKey"));
	for owner in 0..2 {
		assert_eq!(control("restart", json!({"index":owner})).await, 200);
	}
	for client in &h.clients {
		assert_eq!(
			client
				.get_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.send()
				.await
				.unwrap_err()
				.code(),
			Some("ServiceUnavailable")
		);
	}
	for (route, bucket) in [("A", "local-a"), ("B", "local-b")] {
		let stats = control_json("stats", json!({"route":route})).await;
		assert_eq!(
			stats["watchedPaths"][format!("/{bucket}/{}", target.key)]["GET"].as_u64().unwrap_or(0),
			0,
			"cached SDK clients must not bypass the epoch gate"
		);
		assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
	}
	h.cleanup_target(&target).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"scope":"local durable recovery gate; physical PG HA is a separate target","nativeReadsAfterLoss":0,"recoveryRequired":true})
	);
	h.f.stop().await;
}
