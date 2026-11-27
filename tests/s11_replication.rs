#![deny(unsafe_code)]

use s3_hydra::runtime::config::Config;
use serde_json::{Value, json};

#[path = "s11/apply.rs"]
mod apply;
#[path = "s11/catalog.rs"]
mod catalog;
#[path = "s11/config_apply.rs"]
mod config_apply;
#[path = "s11/crashes.rs"]
mod crashes;
#[path = "s11/duplicate_budget.rs"]
mod duplicate_budget;
#[path = "s11/exact_delete.rs"]
mod exact_delete;
#[path = "s11/journal.rs"]
mod journal;
#[path = "s11/multipart.rs"]
mod multipart;
#[path = "s11/requirements.rs"]
mod requirements;
#[path = "s11/rpc_deadline.rs"]
mod rpc_deadline;
#[path = "s11/support.rs"]
mod support;
#[path = "s11/transport.rs"]
mod transport;
#[path = "s11/wire.rs"]
mod wire;

fn configuration() -> Value {
	json!({
		"installationId":"a8bcc57e-1618-4cbd-85a8-734ab50f61e1",
		"siteId":"40fd8423-820f-4d4e-aaaf-96281da17448",
		"instanceId":"88984018-a089-4d54-a1a8-fbf91bcb58cf",
		"listeners":{"s3":"127.0.0.1:19000","management":"127.0.0.1:19001","peer":"127.0.0.1:19002","operations":"127.0.0.1:19090"},
		"database":{"dsnEnv":"HYDRA_TEST_PG","migrationDsnEnv":"HYDRA_TEST_MIGRATION","tlsRequired":true,"pool":{"foreground":16,"background":8,"management":4}},
		"encryption":{"keyRingEnv":"HYDRA_TEST_KEK"},"bootstrap":{"loginEnv":"HYDRA_TEST_LOGIN","passwordEnv":"HYDRA_TEST_PASSWORD"},
		"replication":{"rejoin":{"manualReviewAfter":"14d"}},
		"limits":{"bodyMemoryBytes":67108864,"maxClientRequests":32,"chunkBytes":262144,"sourceQueueChunks":4,"smallObjectThresholdBytes":1048576,"repairConcurrency":8},
		"management":{"maxRequestBodyBytes":262144,"publicOrigin":"https://localhost:19443"}
	})
}

#[tokio::test]
async fn p11_configuration_accepts_opt_in_peer_and_keeps_legacy_default() {
	let mut input = configuration();
	assert!(Config::parse(&input.to_string()).is_ok());
	input["replication"]["enabled"] = json!(true);
	input["replication"]["initialPrimarySiteId"] = input["siteId"].clone();
	input["replication"]["peer"] = json!({
		"sites":[{"id":input["siteId"],"name":"site-one","endpoint":"https://localhost:19002"}],
		"caCertPath":"fixture/ca.crt","certPath":"fixture/peer.crt","keyPath":"fixture/peer.key"
	});
	assert!(Config::parse(&input.to_string()).is_ok(), "P11 peer configuration must be explicitly supported");
	let db = support::Database::fresh(false).await;
	let fixture = std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap();
	let mut runtime = Config::parse(&fixture).unwrap();
	runtime.replication.peer.sites[1].id = runtime.replication.peer.sites[0].id;
	assert!(runtime.validate(s3_hydra::runtime::config::CommandKind::Serve).is_err());
	support::evidence("T11-CONFIG:roster");
	let runtime = Config::parse(&fixture).unwrap();
	for (event, message, fields) in [(4096, 4352, 64), (262144, 1048576, 16)] {
		let mut lower = Config::parse(&fixture).unwrap();
		lower.replication.peer.max_event_bytes = event;
		lower.replication.peer.max_message_bytes = message;
		lower.replication.peer.action_group_fields = fields;
		assert!(
			lower.validate(s3_hydra::runtime::config::CommandKind::Serve).is_err(),
			"P11 must reject wire limits that transactional capture does not implement"
		);
	}
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,'populated','P11','full_access','active')",
		&[&uuid::Uuid::new_v4()],
	)
	.await
	.unwrap();
	assert!(matches!(
		s3_hydra::replication::bootstrap::initialize(&tx, &runtime).await,
		Err(s3_hydra::state::StateError::PeerBootstrapRequired)
	));
	support::evidence("T11-CONFIG:fresh-only");
	support::evidence("T11-CONFIG:legacy-default");
	support::evidence("T11-CONFIG:opt-in");
}
