use clap::Parser;
use s3_hydra::runtime::serve::operations_router;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[test]
fn cli_exposes_only_explicit_foundation_commands() {
	for command in ["serve", "migrate", "bootstrap-admin"] {
		assert!(
			s3_hydra::runtime::cli::Cli::try_parse_from(["s3-hydra", command, "--config", "test.json"]).is_ok(),
			"{command}"
		);
	}
	assert!(s3_hydra::runtime::cli::Cli::try_parse_from(["s3-hydra", "serve", "--config", "test.json", "--lab-stdin-shutdown"]).is_ok());
	assert!(s3_hydra::runtime::cli::Cli::try_parse_from(["s3-hydra", "serve"]).is_err());
}

#[tokio::test]
async fn invalid_state_configuration_and_bootstrap_are_safe_errors() {
	let root = std::env::temp_dir().join(format!("hydra-p00-unavailable-{}", uuid::Uuid::new_v4()));
	std::fs::create_dir_all(&root).unwrap();
	let file = root.join("config.json");
	std::fs::write(&file, super::valid_json().to_string()).unwrap();
	for command in ["migrate", "bootstrap-admin"] {
		let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_s3-hydra"))
			.arg(command)
			.arg("--config")
			.arg(&file)
			.env("HYDRA_TEST_PG", "canary-pg")
			.env("HYDRA_TEST_MIGRATION", "canary-migration")
			.env("HYDRA_TEST_KEK", "canary-kek")
			.env("HYDRA_TEST_LOGIN", "canary-login")
			.env("HYDRA_TEST_PASSWORD", "canary-password")
			.output()
			.await
			.unwrap();
		assert!(!output.status.success());
		let error = String::from_utf8(output.stderr).unwrap();
		assert!(error.contains("state_configuration"), "{error}");
		assert!(!error.contains("canary-"));
	}
	std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn serve_rejects_invalid_pg_without_leaking_credentials() {
	let root = std::env::temp_dir().join(format!("hydra-p02-invalid-{}", uuid::Uuid::new_v4()));
	std::fs::create_dir_all(&root).unwrap();
	let file = root.join("config.json");
	std::fs::write(&file, super::valid_json().to_string()).unwrap();
	let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_s3-hydra"))
		.args(["serve", "--config"])
		.arg(file)
		.env("HYDRA_TEST_PG", "canary-pg-not-a-real-password")
		.env("HYDRA_TEST_KEK", "canary-kek-not-a-real-key")
		.output()
		.await
		.unwrap();
	assert!(!output.status.success());
	let error = String::from_utf8(output.stderr).unwrap();
	assert!(error.contains("state_configuration"));
	assert!(!error.contains("canary-"));
	assert!(output.stdout.is_empty());
	std::fs::remove_dir_all(root).unwrap();
}

async fn request(address: std::net::SocketAddr, path: &str) -> String {
	let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
	stream
		.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes())
		.await
		.unwrap();
	let mut response = String::new();
	stream.read_to_string(&mut response).await.unwrap();
	response
}

#[tokio::test]
async fn operations_liveness_does_not_claim_s3_or_management_readiness() {
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let (shutdown, done) = tokio::sync::oneshot::channel::<()>();
	let server = tokio::spawn(async move {
		axum::serve(listener, operations_router())
			.with_graceful_shutdown(async {
				let _ = done.await;
			})
			.await
			.unwrap();
	});
	let live = request(address, "/livez").await;
	assert!(live.starts_with("HTTP/1.1 200"), "{live}");
	let ready = request(address, "/readyz").await;
	assert!(ready.starts_with("HTTP/1.1 503"), "{ready}");
	assert!(ready.contains("\"s3Ready\":false"), "{ready}");
	assert!(ready.contains("\"managementReady\":false"), "{ready}");
	assert!(ready.contains("\"stage\":\"P02\""), "{ready}");
	assert!(request(address, "/api/v1/status").await.starts_with("HTTP/1.1 404"));
	shutdown.send(()).unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(3), server).await.unwrap().unwrap();
}
