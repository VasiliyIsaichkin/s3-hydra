use super::{
	control::{control, control_json},
	data,
	support::Fixture,
	versioned,
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

async fn metrics(port: u64) -> String {
	let mut socket = tokio::net::TcpStream::connect(("127.0.0.1", port as u16)).await.unwrap();
	socket
		.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
		.await
		.unwrap();
	let mut text = String::new();
	socket.read_to_string(&mut text).await.unwrap();
	text
}

#[tokio::test]
async fn t09_hot_peer_waiting_for_auth_pauses_idle_observer_and_crash_hint_expires() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-site-pressure-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"site-pressure".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let admin = f.login().await;
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let direct = data::client(
		f.config.config.listeners.s3,
		keys["sensitive"]["accessKeyId"].as_str().unwrap(),
		keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let mut owner = f.owner.get().await.unwrap();
	let tx = owner.transaction().await.unwrap();
	let material: Uuid = tx
		.query_one(
			"SELECT id FROM key_material WHERE access_key_id=$1 FOR UPDATE",
			&[&keys["sensitive"]["accessKeyId"].as_str().unwrap()],
		)
		.await
		.unwrap()
		.get(0);
	let mut requests = Vec::new();
	for _ in 0..8 {
		let client = direct.clone();
		let name = key.clone();
		requests.push(tokio::spawn(async move {
			client.get_object().bucket(bucket.to_string()).key(name).send().await.is_ok()
		}));
	}
	let peer_port = manifest["ports"]["hydra"][1]["operations"].as_u64().unwrap();
	tokio::time::timeout(Duration::from_secs(4), async {
		loop {
			let text = metrics(peer_port).await;
			if text.lines().any(|l| l == "s3_hydra_foreground_site_pressure 1") {
				assert!(
					text.lines().any(|l| l == "s3_hydra_foreground_inflight_requests 0"),
					"the protected peer must actually be idle"
				);
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("pressure publication cannot wait behind the blocked foreground auth pool");
	let before_a = control_json("stats", json!({"route":"A"})).await;
	let before_b = control_json("stats", json!({"route":"B"})).await;
	let mut operations = Vec::new();
	for (source, _) in &sources {
		let path = format!("/buckets/{bucket}/sources/{source}");
		let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
		let result = f
			.call("POST", &format!("{path}/reconcile"), json!({}), &admin, old.body["revision"].as_str(), None)
			.await;
		assert_eq!(result.status, 202);
		operations.push(Uuid::parse_str(result.body["id"].as_str().unwrap()).unwrap());
	}
	tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			if metrics(peer_port).await.lines().any(|l| l == "s3_hydra_observer_foreground_waiters 1") {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("idle process must defer its own scan for the busy peer");
	assert_eq!(
		before_a["operations"]["list"],
		control_json("stats", json!({"route":"A"})).await["operations"]["list"]
	);
	assert_eq!(
		before_b["operations"]["list"],
		control_json("stats", json!({"route":"B"})).await["operations"]["list"]
	);
	let producer: Uuid = tx
		.query_one(
			"SELECT instance_id FROM site_foreground_pressure WHERE site_id=$1 ORDER BY until_at DESC LIMIT 1",
			&[&f.config.config.site_id],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(control("stop", json!({"index":0,"hard":true})).await, 200);
	tx.commit().await.unwrap();
	drop(owner);
	for request in requests {
		tokio::time::timeout(Duration::from_secs(10), request).await.unwrap().unwrap();
	}
	// The producer is confirmed dead. Advance only its observer lease, not the
	// workload hint: that hint must expire naturally without another notification.
	f.owner
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE observation_checkpoint SET lease_until=clock_timestamp()-interval '1 second' WHERE lease_owner=$1",
			&[&producer],
		)
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(25), async {
		loop {
			let n: i64 = f
				.owner
				.get()
				.await
				.unwrap()
				.query_one("SELECT count(*) FROM source_operation WHERE id=ANY($1) AND state='succeeded'", &[&operations])
				.await
				.unwrap()
				.get(0);
			if n == 2 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(25)).await;
		}
	})
	.await
	.expect("dead peer's short-lived pressure cannot strand scheduled work");
	assert!(!metrics(peer_port).await.lines().any(|l| l == "s3_hydra_foreground_site_pressure 1"));
	let _ = material;
	assert_eq!(control("restart", json!({"index":0})).await, 200);
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}
