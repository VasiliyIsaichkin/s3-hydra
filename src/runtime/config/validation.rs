use super::{CommandKind, Config, ConfigError};
use std::collections::HashSet;

pub(super) fn valid_env_name(name: &str) -> bool {
	!name.is_empty()
		&& name.len() <= 128
		&& name
			.bytes()
			.enumerate()
			.all(|(index, character)| character == b'_' || character.is_ascii_uppercase() || (index > 0 && character.is_ascii_digit()))
}

impl Config {
	pub(super) fn validate_fields(&self, command: CommandKind) -> Result<(), ConfigError> {
		self.validate_peer(!matches!(command, CommandKind::Migrate | CommandKind::BootstrapAdmin))?;
		if self.recovery.staging_bytes < 1048576
			|| self.recovery.export_timeout.as_secs() == 0
			|| self.recovery.export_timeout.as_secs() > 86400
			|| self.recovery.safe_replay_retention.as_secs() < 14 * 86400
			|| self.recovery.safe_replay_retention.as_secs() > 31536000
			|| self.recovery.gc_interval.as_secs() < 30
			|| self.recovery.gc_interval.as_secs() > 31536000
			|| self.recovery.automatic_snapshot_interval.as_secs() < 86400
			|| self.recovery.automatic_snapshot_interval.as_secs() > 31536000
			|| self.recovery.automatic_snapshot_eligible_bytes < 1048576
		{
			return Err(ConfigError::Invalid("recovery"));
		}
		let invalid = |field| ConfigError::Invalid(field);
		if !matches!(self.replication.default_partition_background.as_str(), "defer" | "local_primary") {
			return Err(invalid("replication.defaultPartitionBackground"));
		}
		if self.shutdown.grace_period < std::time::Duration::from_secs(1) || self.shutdown.grace_period > std::time::Duration::from_secs(300) {
			return Err(invalid("shutdown.gracePeriod"));
		}
		if !(1..=65536).contains(&self.connections.max_connections)
			|| !(1..=1024).contains(&self.connections.max_h2_streams)
			|| self.connections.header_timeout > std::time::Duration::from_secs(60)
		{
			return Err(invalid("connections"));
		}
		let observer = &self.observation;
		if !(1..=1000).contains(&observer.page_size)
			|| !(1..=64).contains(&observer.max_active_scans)
			|| !(1..=10000).contains(&observer.list_per_second)
			|| !(1..=10000).contains(&observer.head_per_second)
			|| observer.default_scan_interval.as_secs() == 0
			|| observer.default_scan_interval.as_secs() > 31536000
			|| observer.default_native_audit_interval.as_secs() == 0
			|| observer.default_native_audit_interval.as_secs() > 31536000
			|| !(30..=86400).contains(&observer.queue_poll_interval.as_secs())
		{
			return Err(invalid("observation"));
		}
		if !s3s::region::Region::is_valid(&self.frontend.region)
			|| self.frontend.region.len() > 64
			|| s3s::host::MultiDomain::new(&self.frontend.virtual_host_domains).is_err()
			|| self.frontend.max_signed_chunk_bytes == 0
			|| self.frontend.max_signed_chunk_bytes > self.limits.body_memory_bytes as usize / 2
		{
			return Err(invalid("frontend"));
		}
		let ids = [self.installation_id, self.site_id, self.instance_id];
		if ids.iter().any(uuid::Uuid::is_nil) || ids.into_iter().collect::<HashSet<_>>().len() != 3 {
			return Err(invalid("installationId/siteId/instanceId"));
		}
		let listeners = [self.listeners.s3, self.listeners.management, self.listeners.peer, self.listeners.operations];
		if listeners
			.iter()
			.any(|address| address.port() == 0 || (!self.listeners.allow_non_loopback && !address.ip().is_loopback()))
			|| listeners.iter().map(|address| address.port()).collect::<HashSet<_>>().len() != 4
		{
			return Err(invalid("listeners"));
		}
		for (field, name) in [
			("database.dsnEnv", &self.database.dsn_env),
			("database.migrationDsnEnv", &self.database.migration_dsn_env),
			("encryption.keyRingEnv", &self.encryption.key_ring_env),
			("bootstrap.loginEnv", &self.bootstrap.login_env),
			("bootstrap.passwordEnv", &self.bootstrap.password_env),
		] {
			if !valid_env_name(name) {
				return Err(invalid(field));
			}
		}
		if self.database.dsn_env == self.database.migration_dsn_env || !self.database.tls_required {
			return Err(invalid("database"));
		}
		if self.database.recovery_epoch < 0 {
			return Err(invalid("database.recoveryEpoch"));
		}
		if let Some(path) = &self.database.ca_cert_path
			&& !path.is_file()
		{
			return Err(invalid("database.caCertPath"));
		}
		if [self.database.pool.foreground, self.database.pool.background, self.database.pool.management]
			.iter()
			.any(|size| *size == 0 || *size > 1024)
		{
			return Err(invalid("database.pool"));
		}
		let limits = &self.limits;
		if limits.body_memory_bytes == 0
			|| limits.body_memory_bytes > u32::MAX as u64
			|| limits.chunk_bytes == 0
			|| limits.source_queue_chunks == 0
			|| limits.small_object_threshold_bytes == 0
			|| limits.small_object_threshold_bytes > limits.body_memory_bytes
			|| limits.max_client_requests == 0
			|| limits.max_client_requests > 65536
			|| limits.repair_concurrency == 0
			|| limits.repair_concurrency > limits.max_client_requests
		{
			return Err(invalid("limits"));
		}
		let queue_budget = limits
			.source_queue_chunks
			.checked_add(1)
			.and_then(|count| count.checked_mul(limits.chunk_bytes));
		if queue_budget.is_none_or(|bytes| bytes > limits.body_memory_bytes) {
			return Err(invalid("limits.bodyMemoryBytes"));
		}
		if self.management.max_request_body_bytes == 0 || self.management.max_request_body_bytes > limits.body_memory_bytes {
			return Err(invalid("management.maxRequestBodyBytes"));
		}
		let events = &self.management.events;
		if !(1..=128).contains(&events.max_connections)
			|| !(1..=events.max_connections).contains(&events.max_connections_per_session)
			|| !(2048..=16 * 1024 * 1024).contains(&events.memory_bytes)
			|| !(2048..=events.memory_bytes.min(1024 * 1024)).contains(&events.pending_bytes)
			|| !(1..=128).contains(&events.pending_events)
			|| !(1..=32768).contains(&events.journal_events)
			|| !(2048..=64 * 1024 * 1024).contains(&events.journal_bytes)
			|| !(1..=86400).contains(&events.retention_seconds)
			|| !(100..=5000).contains(&events.coalesce_ms)
			|| !(1..=60).contains(&events.heartbeat_seconds)
		{
			return Err(invalid("management.events"));
		}
		let mut origins = HashSet::new();
		let origin = url::Url::parse(&self.management.public_origin).map_err(|_| invalid("management.publicOrigin"))?;
		if crate::sources::https_origin(&origin).as_deref() != Some(self.management.public_origin.as_str()) {
			return Err(invalid("management.publicOrigin"));
		}
		for profile in &self.sources.tls_trust_profiles {
			let parsed = url::Url::parse(&profile.endpoint_origin).map_err(|_| invalid("sources.tlsTrustProfiles"))?;
			if parsed.scheme() != "https"
				|| parsed.host_str().is_none()
				|| !parsed.username().is_empty()
				|| parsed.password().is_some()
				|| parsed.path() != "/"
				|| parsed.query().is_some()
				|| parsed.fragment().is_some()
				|| crate::sources::https_origin(&parsed).as_deref() != Some(profile.endpoint_origin.as_str())
				|| !profile.ca_cert_path.is_file()
				|| !origins.insert(&profile.endpoint_origin)
			{
				return Err(invalid("sources.tlsTrustProfiles"));
			}
		}
		Ok(())
	}
}
