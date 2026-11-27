use super::positive_duration;
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf, time::Duration};
use uuid::Uuid;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
	pub installation_id: Uuid,
	pub site_id: Uuid,
	#[serde(default, deserialize_with = "non_nil_uuid")]
	pub instance_id: Uuid,
	pub instance_id_env: Option<String>,
	pub listeners: Listeners,
	pub database: Database,
	pub encryption: Encryption,
	pub bootstrap: Bootstrap,
	pub replication: Replication,
	pub limits: Limits,
	pub management: Management,
	#[serde(default)]
	pub frontend: Frontend,
	#[serde(default)]
	pub sources: Sources,
	#[serde(default)]
	pub observation: Observation,
	#[serde(default)]
	pub shutdown: Shutdown,
	#[serde(default)]
	pub connections: Connections,
	#[serde(default)]
	pub recovery: Recovery,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Recovery {
	pub staging_bytes: i64,
	#[serde(deserialize_with = "positive_duration")]
	pub export_timeout: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub safe_replay_retention: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub gc_interval: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub automatic_snapshot_interval: Duration,
	pub automatic_snapshot_eligible_bytes: i64,
}
impl Default for Recovery {
	fn default() -> Self {
		Self {
			staging_bytes: 512 * 1024 * 1024,
			export_timeout: Duration::from_secs(600),
			safe_replay_retention: Duration::from_secs(14 * 86400),
			gc_interval: Duration::from_secs(3600),
			automatic_snapshot_interval: Duration::from_secs(86400),
			automatic_snapshot_eligible_bytes: 1024 * 1024 * 1024,
		}
	}
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Shutdown {
	#[serde(deserialize_with = "positive_duration")]
	pub grace_period: Duration,
}
impl Default for Shutdown {
	fn default() -> Self {
		Self {
			grace_period: Duration::from_secs(10),
		}
	}
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Connections {
	pub max_connections: usize,
	pub max_h2_streams: u32,
	#[serde(deserialize_with = "positive_duration")]
	pub header_timeout: Duration,
}
impl Default for Connections {
	fn default() -> Self {
		Self {
			max_connections: 256,
			max_h2_streams: 64,
			header_timeout: Duration::from_secs(5),
		}
	}
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Observation {
	pub page_size: usize,
	pub max_active_scans: usize,
	pub list_per_second: u32,
	pub head_per_second: u32,
	#[serde(deserialize_with = "positive_duration")]
	pub default_scan_interval: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub default_native_audit_interval: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub queue_poll_interval: Duration,
}
impl Default for Observation {
	fn default() -> Self {
		Self {
			page_size: 1000,
			max_active_scans: 2,
			list_per_second: 1,
			head_per_second: 10,
			default_scan_interval: Duration::from_secs(86400),
			default_native_audit_interval: Duration::from_secs(86400),
			queue_poll_interval: Duration::from_secs(30),
		}
	}
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Listeners {
	pub s3: SocketAddr,
	pub management: SocketAddr,
	pub peer: SocketAddr,
	pub operations: SocketAddr,
	#[serde(default)]
	pub allow_non_loopback: bool,
}

fn non_nil_uuid<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Uuid, D::Error> {
	let id = Uuid::deserialize(deserializer)?;
	if id.is_nil() {
		return Err(serde::de::Error::custom("instance ID must not be nil"));
	}
	Ok(id)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Database {
	pub dsn_env: String,
	pub migration_dsn_env: String,
	pub tls_required: bool,
	pub ca_cert_path: Option<PathBuf>,
	pub pool: Pool,
	#[serde(default)]
	pub recovery_epoch: i64,
	#[serde(default)]
	pub history_lost: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Pool {
	pub foreground: usize,
	pub background: usize,
	pub management: usize,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Encryption {
	pub key_ring_env: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Bootstrap {
	pub login_env: String,
	pub password_env: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Replication {
	pub rejoin: Rejoin,
	#[serde(default = "default_partition_background")]
	pub default_partition_background: String,
	#[serde(default)]
	pub enabled: bool,
	#[serde(default)]
	pub initial_primary_site_id: Option<Uuid>,
	#[serde(default)]
	pub peer: super::PeerConfig,
}
fn default_partition_background() -> String {
	"defer".into()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Rejoin {
	#[serde(deserialize_with = "positive_duration")]
	pub manual_review_after: Duration,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Limits {
	pub body_memory_bytes: u64,
	pub max_client_requests: usize,
	pub chunk_bytes: u64,
	pub source_queue_chunks: u64,
	pub small_object_threshold_bytes: u64,
	pub repair_concurrency: usize,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Management {
	pub max_request_body_bytes: u64,
	pub public_origin: String,
	#[serde(default)]
	pub events: ManagementEvents,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ManagementEvents {
	pub max_connections: usize,
	pub max_connections_per_session: usize,
	pub memory_bytes: u32,
	pub pending_events: i64,
	pub pending_bytes: u32,
	pub journal_events: i64,
	pub journal_bytes: i64,
	pub retention_seconds: i64,
	pub coalesce_ms: u64,
	pub heartbeat_seconds: u64,
}
impl Default for ManagementEvents {
	fn default() -> Self {
		Self {
			max_connections: 32,
			max_connections_per_session: 4,
			memory_bytes: 16 * 1024 * 1024,
			pending_events: 128,
			pending_bytes: 1024 * 1024,
			journal_events: 32768,
			journal_bytes: 64 * 1024 * 1024,
			retention_seconds: 600,
			coalesce_ms: 250,
			heartbeat_seconds: 15,
		}
	}
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Frontend {
	pub region: String,
	pub virtual_host_domains: Vec<String>,
	#[serde(default = "signed_chunk_limit")]
	pub max_signed_chunk_bytes: usize,
}
fn signed_chunk_limit() -> usize {
	8 * 1024 * 1024
}
impl Default for Frontend {
	fn default() -> Self {
		Self {
			region: "us-east-1".into(),
			virtual_host_domains: vec!["localhost".into()],
			max_signed_chunk_bytes: signed_chunk_limit(),
		}
	}
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Sources {
	#[serde(default)]
	pub tls_trust_profiles: Vec<TlsTrustProfile>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TlsTrustProfile {
	pub endpoint_origin: String,
	pub ca_cert_path: PathBuf,
}
