use super::{evidence, status};
use crate::scenario::Harness;
use aws_sdk_s3::{Client, error::ProvideErrorMetadata};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

fn configuration(h: &Harness) -> (Value, std::path::PathBuf) {
	let directory = std::path::PathBuf::from(h.manifest["directory"].as_str().unwrap());
	let mut config: Value = serde_json::from_slice(&std::fs::read(directory.join("hydra-0.json")).unwrap()).unwrap();
	config["instanceId"] = json!(Uuid::new_v4());
	let reservations: Vec<_> = (0..4).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
	for (key, socket) in ["s3", "management", "peer", "operations"].into_iter().zip(&reservations) {
		config["listeners"][key] = json!(socket.local_addr().unwrap().to_string());
	}
	let path = directory.join(format!("config-probe-{}.json", Uuid::new_v4()));
	(config, path)
}

pub(super) async fn invalid(h: &Harness) {
	for case in ["read-only", "wrong-identity", "wrong-ca", "wrong-san"] {
		let (mut config, path) = configuration(h);
		let mut dsn = std::env::var("HYDRA_LAB_PG_DSN").unwrap();
		match case {
			"read-only" => {
				dsn = dsn.replace(
					&format!("port={}", h.manifest["ports"]["tcpPg"].as_u64().unwrap()),
					&format!("port={}", h.manifest["ports"]["pgStandby"].as_u64().unwrap()),
				);
			}
			"wrong-identity" => {
				config["installationId"] = json!(Uuid::new_v4());
			}
			"wrong-ca" => {
				config["database"]["caCertPath"] = json!(std::path::PathBuf::from(h.manifest["directory"].as_str().unwrap()).join("private/wrong-ca.crt"));
			}
			_ => {
				dsn = dsn.replace("host=localhost", "host=127.0.0.1");
			}
		}
		std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
		let executable = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/debug/s3-hydra.exe");
		let child = tokio::process::Command::new(executable)
			.arg("serve")
			.arg("--config")
			.arg(&path)
			.arg("--lab-stdin-shutdown")
			.env("HYDRA_LAB_PG_DSN", dsn)
			.stdin(std::process::Stdio::piped())
			.stdout(std::process::Stdio::piped())
			.stderr(std::process::Stdio::piped())
			.kill_on_drop(true)
			.spawn()
			.unwrap();
		let pid = child.id().unwrap();
		let output = tokio::time::timeout(Duration::from_secs(5), child.wait_with_output()).await.unwrap().unwrap();
		assert!(
			!output.status.success(),
			"invalid writer identity/trust must be rejected before serving: {case}"
		);
		std::fs::remove_file(&path).unwrap();
		evidence(
			&[&format!("T10-PG-06:{case}")],
			json!({"pid":pid,"exitCode":output.status.code(),"ownedChildExitObserved":true,"instanceId":config["instanceId"],"listenerServing":false}),
		);
	}
}

pub(super) async fn old_epoch(h: &Harness, key: &str) {
	for case in ["old-epoch", "missing-epoch"] {
		let (mut config, path) = configuration(h);
		config["database"]["historyLost"] = json!(false);
		if case == "old-epoch" {
			config["database"]["recoveryEpoch"] = json!(0);
		} else {
			config["database"].as_object_mut().unwrap().remove("recoveryEpoch");
		}
		std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
		let executable = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/debug/s3-hydra.exe");
		let mut child = tokio::process::Command::new(executable)
			.arg("serve")
			.arg("--config")
			.arg(&path)
			.arg("--lab-stdin-shutdown")
			.stdin(std::process::Stdio::piped())
			.stdout(std::process::Stdio::piped())
			.stderr(std::process::Stdio::piped())
			.kill_on_drop(true)
			.spawn()
			.unwrap();
		let pid = child.id().unwrap();
		let address: std::net::SocketAddr = config["listeners"]["operations"].as_str().unwrap().parse().unwrap();
		tokio::time::timeout(Duration::from_secs(5), async {
			loop {
				if status(address.port(), "/livez").await == 200 {
					break;
				}
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.unwrap();
		assert_eq!(status(address.port(), "/readyz").await, 503);
		let sdk = Client::from_conf(
			h.clients[0]
				.config()
				.to_builder()
				.endpoint_url(format!("http://{}", config["listeners"]["s3"].as_str().unwrap()))
				.build(),
		);
		assert_eq!(
			sdk.get_object().bucket(h.bucket.to_string()).key(key).send().await.unwrap_err().code(),
			Some("ServiceUnavailable")
		);
		drop(child.stdin.take());
		let output = tokio::time::timeout(Duration::from_secs(12), child.wait_with_output()).await.unwrap().unwrap();
		assert!(output.status.success());
		std::fs::remove_file(path).unwrap();
		let blocked: bool =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT epoch=1 AND recovery_required FROM database_recovery", &[])
				.await
				.unwrap()
				.get(0);
		assert!(blocked);
		evidence(
			&[&format!("T10-PG-06:{case}")],
			json!({"pid":pid,"ownedChildExitObserved":true,"ready":false,"recoveryRequired":true,"status":503}),
		);
	}
}
