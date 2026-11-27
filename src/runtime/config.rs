mod model;
mod peer;
mod validation;

pub use model::*;
pub use peer::*;
use secrecy::SecretString;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandKind {
	Serve,
	Migrate,
	BootstrapAdmin,
	BootstrapPeer,
	RecoverS3,
	JoinPeer,
}

#[derive(Debug)]
pub struct ValidatedConfig {
	pub config: Config,
	pub postgres_dsn: Option<SecretString>,
	pub migration_dsn: Option<SecretString>,
	pub master_keyring: Option<SecretString>,
	pub bootstrap_login: Option<SecretString>,
	pub bootstrap_password: Option<SecretString>,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
	#[error("configuration_invalid: JSON не соответствует типизированной конфигурации")]
	InvalidJson,
	#[error("configuration_invalid: недопустимое поле {0}")]
	Invalid(&'static str),
	#[error("environment_missing: обязательная переменная окружения не задана ({0})")]
	MissingEnvironment(&'static str),
}

impl Config {
	pub fn parse(source: &str) -> Result<Self, ConfigError> {
		serde_json::from_str(source).map_err(|_| ConfigError::InvalidJson)
	}

	pub fn validate(self, command: CommandKind) -> Result<ValidatedConfig, ConfigError> {
		self.validate_with_env(command, |name| std::env::var(name).ok())
	}

	pub fn validate_with_env(mut self, command: CommandKind, environment: impl Fn(&str) -> Option<String>) -> Result<ValidatedConfig, ConfigError> {
		if let Some(name) = &self.instance_id_env {
			if !self.instance_id.is_nil() || !validation::valid_env_name(name) {
				return Err(ConfigError::Invalid("instanceId/instanceIdEnv"));
			}
			let value = environment(name).ok_or(ConfigError::MissingEnvironment("instanceIdEnv"))?;
			self.instance_id = value.parse().map_err(|_| ConfigError::Invalid("instanceIdEnv"))?;
		}
		self.validate_fields(command)?;
		let read = |name: &str, field| {
			environment(name)
				.filter(|value| !value.trim().is_empty())
				.map(SecretString::from)
				.ok_or(ConfigError::MissingEnvironment(field))
		};
		let mut result = ValidatedConfig {
			config: self,
			postgres_dsn: None,
			migration_dsn: None,
			master_keyring: None,
			bootstrap_login: None,
			bootstrap_password: None,
		};
		let config = &result.config;
		if command == CommandKind::Migrate {
			result.migration_dsn = Some(read(&config.database.migration_dsn_env, "database.migrationDsnEnv")?);
		} else {
			result.postgres_dsn = Some(read(&config.database.dsn_env, "database.dsnEnv")?);
			result.master_keyring = Some(read(&config.encryption.key_ring_env, "encryption.keyRingEnv")?);
		}
		if command == CommandKind::BootstrapAdmin {
			result.bootstrap_login = Some(read(&config.bootstrap.login_env, "bootstrap.loginEnv")?);
			result.bootstrap_password = Some(read(&config.bootstrap.password_env, "bootstrap.passwordEnv")?);
		}
		Ok(result)
	}
}

pub(crate) fn positive_duration<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
	use serde::Deserialize;
	let source = String::deserialize(deserializer)?;
	let unit_at = source.find(|character: char| !character.is_ascii_digit()).unwrap_or(0);
	let (number, unit) = source.split_at(unit_at);
	let multiplier: u64 = match unit {
		"ms" => 1,
		"s" => 1000,
		"m" => 60_000,
		"h" => 3_600_000,
		"d" => 86_400_000,
		_ => return Err(serde::de::Error::custom("invalid duration unit")),
	};
	let milliseconds = number
		.parse::<u64>()
		.ok()
		.and_then(|value| value.checked_mul(multiplier))
		.filter(|value| *value > 0)
		.ok_or_else(|| serde::de::Error::custom("invalid positive duration"))?;
	Ok(Duration::from_millis(milliseconds))
}
