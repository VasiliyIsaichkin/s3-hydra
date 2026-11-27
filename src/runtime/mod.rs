pub mod cli;
pub mod config;
pub mod lifecycle;
pub mod serve;

#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
	#[error(transparent)]
	Management(#[from] crate::management::ApiError),
	#[error(transparent)]
	State(#[from] crate::state::StateError),
	#[error(transparent)]
	Configuration(#[from] config::ConfigError),
	#[error("configuration_read_failed: файл конфигурации недоступен")]
	ConfigurationRead,
	#[error("unavailable: команда {0} ещё не реализована")]
	Unavailable(&'static str),
	#[error("operations_failed: operations listener завершился с ошибкой")]
	Operations,
}

pub async fn run(cli: cli::Cli) -> Result<(), RuntimeError> {
	let source = std::fs::read_to_string(cli.command.config_path()).map_err(|_| RuntimeError::ConfigurationRead)?;
	let validated = config::Config::parse(&source)?.validate(cli.command.kind())?;
	match cli.command {
		cli::Command::Serve { lab_stdin_shutdown, .. } => {
			let pools = crate::state::database::Pools::new(
				&validated.config.database,
				validated.postgres_dsn.as_ref().ok_or(crate::state::StateError::Configuration)?,
			)?;
			pools.check().await?;
			pools.check_identity(validated.config.installation_id, validated.config.site_id).await?;
			let management = crate::management::Management::new(&validated, pools.management.clone()).await?;
			serve::serve_management(&validated.config, management, pools, lab_stdin_shutdown)
				.await
				.map_err(|error| {
					eprintln!(
						"{}",
						serde_json::json!({"event":"operations_failed","kind":format!("{:?}",error.kind()),"osCode":error.raw_os_error()})
					);
					RuntimeError::Operations
				})
		}
		cli::Command::Migrate { .. } => {
			crate::state::migrations::migrate(&validated).await?;
			Ok(())
		}
		cli::Command::BootstrapAdmin { .. } => {
			let pools = crate::state::database::Pools::new(
				&validated.config.database,
				validated.postgres_dsn.as_ref().ok_or(crate::state::StateError::Configuration)?,
			)?;
			pools.check().await?;
			pools.check_identity(validated.config.installation_id, validated.config.site_id).await?;
			crate::management::bootstrap(&validated, &pools.management).await?;
			println!("bootstrap_completed");
			Ok(())
		}
		cli::Command::JoinPeer { donor_site, .. } => {
			let pools = crate::state::database::Pools::new(
				&validated.config.database,
				validated.postgres_dsn.as_ref().ok_or(crate::state::StateError::Configuration)?,
			)?;
			pools.check().await?;
			pools.check_identity(validated.config.installation_id, validated.config.site_id).await?;
			let operation = crate::recovery::join::begin(&validated, &pools.management, donor_site).await?;
			println!("peer_join_queued:{operation}");
			Ok(())
		}
		cli::Command::BootstrapPeer { .. } | cli::Command::RecoverS3 { .. } => {
			let pools = crate::state::database::Pools::new(
				&validated.config.database,
				validated.postgres_dsn.as_ref().ok_or(crate::state::StateError::Configuration)?,
			)?;
			pools.check().await?;
			pools.check_identity(validated.config.installation_id, validated.config.site_id).await?;
			if validated.config.replication.enabled && matches!(cli.command, cli::Command::BootstrapPeer { .. }) {
				let operation = crate::recovery::bootstrap::arm(&validated, &pools.management).await?;
				println!("peer_bootstrap_capture_enabled:{operation}");
			} else if matches!(cli.command, cli::Command::RecoverS3 { .. }) {
				crate::recovery::reconstruction::arm(&validated, &pools.management).await?;
				println!("s3_reconstruction_inert");
			} else {
				return Err(crate::state::StateError::Configuration.into());
			}
			Ok(())
		}
	}
}
