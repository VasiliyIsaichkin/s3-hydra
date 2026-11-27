#![deny(unsafe_code)]

#[path = "s00/runtime.rs"]
mod runtime;

use s3_hydra::runtime::config::{CommandKind, Config, ConfigError};
use serde_json::{Value, json};

#[test]
fn protobuf_codegen_omits_markdown_source_info() {
	#[derive(prost::Message)]
	struct DescriptorSet {
		#[prost(message, repeated, tag = "1")]
		files: Vec<File>,
	}
	#[derive(prost::Message)]
	struct File {
		#[prost(string, optional, tag = "1")]
		name: Option<String>,
		#[prost(bytes, optional, tag = "9")]
		source_info: Option<Vec<u8>>,
	}
	use prost::Message as _;
	// Independent wire fixture: FileDescriptorSet.file[0].source_code_info={};
	// presence of an empty message must still be detected.
	let positive = DescriptorSet::decode([0x0a, 0x02, 0x4a, 0x00].as_slice()).unwrap();
	assert_eq!(positive.files[0].source_info, Some(Vec::new()));
	let generated = DescriptorSet::decode(include_bytes!(concat!(env!("OUT_DIR"), "/replication.descriptor.bin")).as_slice()).unwrap();
	assert!(generated.files.iter().any(|file| file.name.as_deref() == Some("replication.proto")));
	assert!(
		generated.files.iter().all(|file| file.source_info.is_none()),
		"Markdown source comments must not reach the pinned build-only parser"
	);
}

fn valid_json() -> Value {
	json!({
		"installationId":"a8bcc57e-1618-4cbd-85a8-734ab50f61e1",
		"siteId":"40fd8423-820f-4d4e-aaaf-96281da17448",
		"instanceId":"88984018-a089-4d54-a1a8-fbf91bcb58cf",
		"listeners":{"s3":"127.0.0.1:19000","management":"127.0.0.1:19001",
		  "peer":"127.0.0.1:19002","operations":"127.0.0.1:19090"},
		"database":{"dsnEnv":"HYDRA_TEST_PG","migrationDsnEnv":"HYDRA_TEST_MIGRATION",
		  "tlsRequired":true,"pool":{"foreground":16,"background":8,"management":4}},
		"encryption":{"keyRingEnv":"HYDRA_TEST_KEK"},
		"bootstrap":{"loginEnv":"HYDRA_TEST_LOGIN","passwordEnv":"HYDRA_TEST_PASSWORD"},
		"replication":{"rejoin":{"manualReviewAfter":"14d"}},
		"limits":{"bodyMemoryBytes":67108864,"maxClientRequests":32,"chunkBytes":262144,
		  "sourceQueueChunks":4,"smallObjectThresholdBytes":1048576,"repairConcurrency":8},
		"management":{"maxRequestBodyBytes":262144,"publicOrigin":"https://localhost:19443"}
	})
}

fn injected_env(name: &str) -> Option<String> {
	match name {
		"HYDRA_TEST_PG" | "HYDRA_TEST_MIGRATION" => Some("host=localhost sslmode=verify-full".into()),
		"HYDRA_TEST_KEK" => Some("test-keyring-never-log".into()),
		_ => None,
	}
}

#[test]
fn management_origin_accepts_canonical_https_authority() {
	for (origin, valid) in [
		("https://[::1]:19443", true),
		("https://localhost", true),
		("https://localhost:443", false),
		("http://localhost", false),
		("https://user@localhost", false),
		("file:///local/config", false),
	] {
		let mut cfg = valid_json();
		cfg["management"]["publicOrigin"] = json!(origin);
		let result = Config::parse(&cfg.to_string()).and_then(|cfg| cfg.validate_with_env(CommandKind::Serve, injected_env));
		assert_eq!(result.is_ok(), valid, "{origin}");
	}
}

#[test]
fn t10_shutdown_and_connection_budgets_are_validated_before_network() {
	let mut input = valid_json();
	input["shutdown"] = json!({"gracePeriod":"10s"});
	input["connections"] = json!({"maxConnections":256,"maxH2Streams":64,"headerTimeout":"5s"});
	assert!(
		Config::parse(&input.to_string())
			.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
			.is_ok()
	);
	for (group, field, value) in [
		("shutdown", "gracePeriod", json!("301s")),
		("shutdown", "gracePeriod", json!("999ms")),
		("connections", "maxConnections", json!(0)),
		("connections", "maxH2Streams", json!(0)),
		("connections", "headerTimeout", json!("0s")),
	] {
		let mut bad = input.clone();
		bad[group][field] = value;
		assert!(
			Config::parse(&bad.to_string())
				.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
				.is_err(),
			"{group}.{field}"
		);
	}
}

#[test]
fn observation_runtime_ceilings_and_defaults_are_validated_before_network() {
	let mut input = valid_json();
	input["observation"] = json!({"pageSize":1000,"maxActiveScans":2,"listPerSecond":1,"headPerSecond":10,"defaultScanInterval":"24h","defaultNativeAuditInterval":"24h","queuePollInterval":"30s"});
	assert!(
		Config::parse(&input.to_string())
			.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
			.is_ok(),
		"the explicit default observation configuration must parse"
	);
	for (field, value) in [
		("pageSize", json!(1001)),
		("maxActiveScans", json!(0)),
		("listPerSecond", json!(0)),
		("headPerSecond", json!(0)),
		("defaultScanInterval", json!("0s")),
		("defaultNativeAuditInterval", json!("0s")),
		("queuePollInterval", json!("29s")),
	] {
		let mut bad = input.clone();
		bad["observation"][field] = value;
		assert!(
			Config::parse(&bad.to_string())
				.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
				.is_err(),
			"invalid ceiling/default must be rejected: {field}"
		);
	}
}

#[test]
fn t05_frontend_region_and_domains_are_explicit_validated_config() {
	let mut input = valid_json();
	input["frontend"] = json!({"region":"us-east-1","virtualHostDomains":["localhost"]});
	assert!(
		Config::parse(&input.to_string())
			.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
			.is_ok(),
		"explicit S3 frontend configuration must be accepted"
	);
	for domains in [json!([]), json!(["https://localhost"]), json!(["user@localhost"])] {
		input["frontend"]["virtualHostDomains"] = domains;
		assert!(
			Config::parse(&input.to_string())
				.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
				.is_err()
		);
	}
}

#[test]
fn parses_typed_config_and_keeps_bootstrap_env_command_scoped() {
	let config = Config::parse(&valid_json().to_string()).expect("valid typed JSON");
	let validated = config.validate_with_env(CommandKind::Serve, injected_env).unwrap();
	assert_eq!(validated.config.replication.rejoin.manual_review_after.as_secs(), 14 * 86400);
	assert!(!format!("{validated:?}").contains("test-keyring-never-log"));
}

#[test]
fn peer_migration_and_admin_bootstrap_do_not_need_peer_tls_key_files() {
	let mut input = valid_json();
	let site = input["siteId"].clone();
	input["replication"] = json!({
		"enabled": true,
		"rejoin": {"manualReviewAfter": "14d"},
		"initialPrimarySiteId": site,
		"peer": {
			"sites": [{"id": site, "name": "local", "endpoint": "https://peer.example.invalid"}],
			"caCertPath": "unused/peer-ca.crt",
			"certPath": "unused/peer.crt",
			"keyPath": "unused/peer.key"
		}
	});
	let environment = |name: &str| match name {
		"HYDRA_TEST_LOGIN" => Some("fixture-admin".to_owned()),
		"HYDRA_TEST_PASSWORD" => Some("fixture-admin-password".to_owned()),
		_ => injected_env(name),
	};
	for command in [CommandKind::Migrate, CommandKind::BootstrapAdmin] {
		let result = Config::parse(&input.to_string()).unwrap().validate_with_env(command, environment);
		assert!(result.unwrap().config.replication.enabled);
	}
	let serve = Config::parse(&input.to_string()).unwrap().validate_with_env(CommandKind::Serve, environment);
	assert!(matches!(serve, Err(ConfigError::Invalid("replication.peer.tlsPaths"))));

	input["replication"]["peer"]["sites"] = json!([]);
	let result = Config::parse(&input.to_string()).unwrap().validate_with_env(CommandKind::Migrate, environment);
	assert!(matches!(result, Err(ConfigError::Invalid("replication.peer"))));
}

#[test]
fn rejects_invalid_and_duplicate_ids() {
	for replacement in [json!("bad"), json!("00000000-0000-0000-0000-000000000000"), valid_json()["siteId"].clone()] {
		let mut input = valid_json();
		input["installationId"] = replacement;
		assert!(
			Config::parse(&input.to_string())
				.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
				.is_err()
		);
	}
}

#[test]
fn rejects_zero_unitless_negative_and_overflow_durations() {
	for duration in ["0s", "14", "-1s", "999999999999999999999999d", "1fortnight"] {
		let mut input = valid_json();
		input["replication"]["rejoin"]["manualReviewAfter"] = json!(duration);
		assert!(Config::parse(&input.to_string()).is_err(), "{duration}");
	}
}

#[test]
fn rejects_nonloopback_conflicting_and_zero_listeners() {
	for address in ["0.0.0.0:9000", "192.0.2.1:9000", "127.0.0.1:19001", "127.0.0.1:0"] {
		let mut input = valid_json();
		input["listeners"]["s3"] = json!(address);
		assert!(
			Config::parse(&input.to_string())
				.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
				.is_err(),
			"{address}"
		);
	}
}

#[test]
fn p16_network_listeners_require_explicit_consent_and_distinct_ports() {
	let mut input = valid_json();
	input["listeners"]["s3"] = json!("0.0.0.0:19000");
	input["listeners"]["allowNonLoopback"] = json!(true);
	assert!(
		Config::parse(&input.to_string())
			.and_then(|config| config.validate_with_env(CommandKind::Serve, injected_env))
			.is_ok(),
		"explicit container binding must be accepted"
	);
	input["listeners"]["management"] = json!("0.0.0.0:19000");
	assert!(
		Config::parse(&input.to_string())
			.and_then(|config| config.validate_with_env(CommandKind::Serve, injected_env))
			.is_err()
	);
}

#[test]
fn p16_instance_identity_uses_exactly_one_valid_uuid_source() {
	let mut pod = valid_json();
	let instance = pod.as_object_mut().unwrap().remove("instanceId").unwrap();
	pod["instanceIdEnv"] = json!("HYDRA_POD_UID");
	let env = |name: &str| match name {
		"HYDRA_POD_UID" => Some(instance.as_str().unwrap().into()),
		_ => injected_env(name),
	};
	let validated = Config::parse(&pod.to_string()).unwrap().validate_with_env(CommandKind::Serve, env).unwrap();
	assert_eq!(validated.config.instance_id.to_string(), instance.as_str().unwrap());
	assert!(
		Config::parse(&pod.to_string())
			.unwrap()
			.validate_with_env(CommandKind::Serve, injected_env)
			.is_err()
	);
	for invalid in ["not-a-uuid", "00000000-0000-0000-0000-000000000000", pod["siteId"].as_str().unwrap()] {
		let env = |name: &str| if name == "HYDRA_POD_UID" { Some(invalid.into()) } else { injected_env(name) };
		assert!(Config::parse(&pod.to_string()).unwrap().validate_with_env(CommandKind::Serve, env).is_err());
	}
	pod["instanceId"] = json!("00000000-0000-0000-0000-000000000000");
	assert!(
		Config::parse(&pod.to_string())
			.and_then(|config| config.validate_with_env(CommandKind::Serve, env))
			.is_err()
	);
	pod["instanceId"] = instance.clone();
	assert!(
		Config::parse(&pod.to_string())
			.and_then(|config| config.validate_with_env(CommandKind::Serve, env))
			.is_err()
	);
}

#[test]
fn rejects_zero_concurrency_and_impossible_memory_budgets() {
	for (field, value) in [
		("bodyMemoryBytes", 1),
		("chunkBytes", 0),
		("sourceQueueChunks", 0),
		("maxClientRequests", 0),
		("repairConcurrency", 0),
		("smallObjectThresholdBytes", 67108865),
	] {
		let mut input = valid_json();
		input["limits"][field] = json!(value);
		assert!(
			Config::parse(&input.to_string())
				.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
				.is_err(),
			"{field}"
		);
	}
}

#[test]
fn missing_env_is_checked_without_printing_values() {
	let config = Config::parse(&valid_json().to_string()).unwrap();
	let error = config.validate_with_env(CommandKind::Serve, |_| None).unwrap_err();
	assert!(error.to_string().contains("environment"));
	let config = Config::parse(&valid_json().to_string()).unwrap();
	assert!(config.validate_with_env(CommandKind::BootstrapAdmin, injected_env).is_err());
}

#[test]
fn rejects_inline_secrets_unknown_fields_and_disabled_tls() {
	for (field, value) in [("dsn", json!("CANARY_INLINE_PASSWORD")), ("tlsRequired", json!(false))] {
		let mut input = valid_json();
		input["database"][field] = value;
		let error = Config::parse(&input.to_string())
			.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
			.unwrap_err();
		assert!(!format!("{error:?}").contains("CANARY_INLINE_PASSWORD"));
	}
}

#[test]
fn vendored_protoc_rejects_bad_tags_and_unknown_types() {
	let root = std::env::temp_dir().join(format!("hydra-p00-proto-{}", uuid::Uuid::new_v4()));
	std::fs::create_dir_all(&root).unwrap();
	for (name, body) in [
		("badtag", "message Bad { bytes value = 0; }"),
		("badtype", "message Bad { Missing value = 1; }"),
		("duplicate_tag", "message Bad { bytes first = 1; oneof choice { bytes second = 1; } }"),
	] {
		let file = root.join(format!("{name}.proto"));
		std::fs::write(&file, format!("syntax = \"proto3\"; package test; {body}")).unwrap();
		let output = std::process::Command::new(protoc_bin_vendored::protoc_bin_path().unwrap())
			.arg(format!("--proto_path={}", root.display()))
			.arg(format!("--descriptor_set_out={}", root.join("output.pb").display()))
			.arg(&file)
			.output()
			.unwrap();
		assert!(!output.status.success(), "negative protobuf {name} accepted");
		assert!(!output.stderr.is_empty());
		if name == "duplicate_tag" {
			let diagnostic = String::from_utf8(output.stderr).unwrap();
			assert!(
				diagnostic.contains("Field number 1 has already been used"),
				"unexpected duplicate tag diagnostic: {diagnostic}"
			);
		}
	}
	std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn rejects_unscoped_or_insecure_source_tls_trust() {
	for origin in [
		"http://localhost:19100",
		"https://localhost:19100/path",
		"https://user:password@localhost:19100",
		"https://localhost:19100?query=1",
	] {
		let mut input = valid_json();
		input["sources"] = json!({"tlsTrustProfiles":[{"endpointOrigin":origin,"caCertPath":"LICENSE"}]});
		assert!(
			Config::parse(&input.to_string())
				.and_then(|c| c.validate_with_env(CommandKind::Serve, injected_env))
				.is_err()
		);
	}
}

#[test]
fn canonical_generated_proto_preserves_integer_and_byte_fields() {
	use prost::Message;
	let value = s3_hydra::replication::Clock {
		utc_ms: -1,
		logical_counter: u64::MAX,
		site_id: vec![7; 16],
		action_id: vec![9; 16],
	};
	let encoded = value.encode_to_vec();
	assert_eq!(s3_hydra::replication::Clock::decode(encoded.as_slice()).unwrap(), value);
}
