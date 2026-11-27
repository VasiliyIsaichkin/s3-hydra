use super::{Config, ConfigError, positive_duration};
use serde::Deserialize;
use std::{collections::HashSet, path::PathBuf, time::Duration};
use uuid::Uuid;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PeerSite {
	pub id: Uuid,
	pub name: String,
	pub endpoint: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct PeerConfig {
	pub sites: Vec<PeerSite>,
	pub ca_cert_path: PathBuf,
	pub cert_path: PathBuf,
	pub key_path: PathBuf,
	pub batch_events: usize,
	pub max_event_bytes: usize,
	pub max_message_bytes: usize,
	pub action_group_fields: usize,
	pub metadata_memory_bytes: usize,
	pub concurrent_rpcs: usize,
	pub pg_pool_size: usize,
	#[serde(deserialize_with = "positive_duration")]
	pub heartbeat_interval: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub connect_timeout: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub rpc_timeout: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub connector_lease: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub connector_renewal: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub hint_ttl: Duration,
	#[serde(deserialize_with = "positive_duration")]
	pub hint_refresh: Duration,
}

impl Default for PeerConfig {
	fn default() -> Self {
		Self {
			sites: Vec::new(),
			ca_cert_path: PathBuf::new(),
			cert_path: PathBuf::new(),
			key_path: PathBuf::new(),
			batch_events: 100,
			max_event_bytes: 262144,
			max_message_bytes: 1048576,
			action_group_fields: 64,
			metadata_memory_bytes: 33554432,
			concurrent_rpcs: 2,
			pg_pool_size: 2,
			heartbeat_interval: Duration::from_secs(5),
			connect_timeout: Duration::from_secs(3),
			rpc_timeout: Duration::from_secs(5),
			connector_lease: Duration::from_secs(15),
			connector_renewal: Duration::from_secs(5),
			hint_ttl: Duration::from_secs(15),
			hint_refresh: Duration::from_secs(5),
		}
	}
}

impl Config {
	pub(super) fn validate_peer(&self, require_tls_files: bool) -> Result<(), ConfigError> {
		if !self.replication.enabled {
			return Ok(());
		}
		let invalid = || ConfigError::Invalid("replication.peer");
		let peer = &self.replication.peer;
		let mut ids = HashSet::new();
		let mut names = HashSet::new();
		let mut endpoints = HashSet::new();
		for site in &peer.sites {
			let endpoint = url::Url::parse(&site.endpoint).map_err(|_| invalid())?;
			if site.id.is_nil()
				|| site.name.is_empty()
				|| site.name.len() > 200
				|| !ids.insert(site.id)
				|| !names.insert(&site.name)
				|| !endpoints.insert(endpoint.as_str().to_owned())
				|| endpoint.scheme() != "https"
				|| endpoint.host_str().is_none()
				|| !endpoint.username().is_empty()
				|| endpoint.password().is_some()
				|| endpoint.path() != "/"
				|| endpoint.query().is_some()
				|| endpoint.fragment().is_some()
			{
				return Err(invalid());
			}
		}
		if !ids.contains(&self.site_id) || !self.replication.initial_primary_site_id.is_some_and(|primary| ids.contains(&primary)) {
			return Err(invalid());
		}
		if require_tls_files && [&peer.ca_cert_path, &peer.cert_path, &peer.key_path].iter().any(|path| !path.is_file()) {
			return Err(ConfigError::Invalid("replication.peer.tlsPaths"));
		}
		if !(1..=100).contains(&peer.batch_events)
			// Protocol v1 capture has fixed limits. Do not advertise smaller
			// receiver limits that could strand an already committed local event.
			|| peer.max_event_bytes != 262144
			|| peer.max_message_bytes != 1048576
			|| peer.action_group_fields != 64
			|| !(1..=2).contains(&peer.concurrent_rpcs)
			|| peer.metadata_memory_bytes < peer.concurrent_rpcs * 16777216
			|| peer.metadata_memory_bytes > 268435456
			|| !(1..=64).contains(&peer.pg_pool_size)
			|| peer.heartbeat_interval > Duration::from_secs(60)
			|| peer.connect_timeout > Duration::from_secs(30)
			|| peer.rpc_timeout > Duration::from_secs(60)
			|| peer.connector_renewal >= peer.connector_lease
			|| peer.connector_lease < peer.rpc_timeout + peer.connector_renewal
			|| peer.connector_lease > Duration::from_secs(300)
			|| peer.hint_ttl > Duration::from_secs(60)
			|| peer.hint_refresh >= peer.hint_ttl
		{
			return Err(invalid());
		}
		Ok(())
	}
}
