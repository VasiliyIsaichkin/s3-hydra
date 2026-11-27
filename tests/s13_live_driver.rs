//! A local lab driver, never an administrative endpoint. The ignored test is
//! invoked by the owned runner; ordinary cargo test does not mutate live state.
#![deny(unsafe_code)]

use s3_hydra::{
	runtime::config::{CommandKind, Config},
	state::{database, projection::Candidate},
};
use std::{io::Write, path::PathBuf};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires an owned live lab and an explicit stdin barrier"]
async fn p13_live_projection_cutover_driver() {
	let run: Uuid = std::env::var("HYDRA_P13_DRIVER_RUN").expect("owned run required").parse().expect("run UUID");
	assert!(!run.is_nil());
	let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".local/lab").join(run.to_string());
	let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(directory.join("manifest.json")).expect("owned manifest")).expect("manifest JSON");
	assert_eq!(manifest["runId"].as_str(), Some(run.to_string().as_str()));
	let path = directory.join("migration.json");
	let config = Config::parse(&std::fs::read_to_string(path).expect("owned config"))
		.expect("config shape")
		.validate(CommandKind::Serve)
		.expect("owned TLS config");
	assert_eq!(manifest["installationId"].as_str(), Some(config.config.installation_id.to_string().as_str()));
	assert_eq!(manifest["geo"]["sites"][0]["id"].as_str(), Some(config.config.site_id.to_string().as_str()));
	let dsn: tokio_postgres::Config = std::env::var("HYDRA_LAB_PG_DSN").expect("owned DSN required").parse().expect("DSN shape");
	assert_eq!(dsn.get_dbname(), Some("hydra_lab"));
	assert!(
		dsn.get_hosts()
			.iter()
			.all(|h| matches!(h, tokio_postgres::config::Host::Tcp(name) if name=="localhost"))
	);
	let expected_port = manifest["ports"]["tcpPg"].as_u64().expect("owned port");
	assert_eq!(dsn.get_ports(), &[u16::try_from(expected_port).expect("port range")]);
	let pool = database::pool(&config.config.database, config.postgres_dsn.as_ref().expect("DSN"), 2).expect("TLS pool");
	let generation: i64 = pool
		.get()
		.await
		.expect("owned PG")
		.query_one("SELECT active_generation FROM hydra.projection_state", &[])
		.await
		.expect("generation")
		.get(0);
	let candidate = Candidate::begin(&pool, generation, Uuid::new_v4(), Uuid::new_v4()).await.expect("candidate");
	candidate.clone_local(&pool).await.expect("clone before native request");
	println!("P13_DRIVER_READY:{generation}");
	std::io::stdout().flush().expect("ready flush");
	let command = tokio::task::spawn_blocking(|| {
		let mut line = String::new();
		std::io::stdin().read_line(&mut line).expect("stdin barrier");
		line
	})
	.await
	.expect("stdin task");
	assert_eq!(command.trim(), "activate");
	candidate.activate(&pool).await.expect("cutover after native completion");
	println!("P13_DRIVER_ACTIVE:{}", candidate.generation);
}
