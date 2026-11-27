use super::config::CommandKind;
use std::path::{Path, PathBuf};

#[derive(clap::Parser, Debug)]
#[command(name = "s3-hydra", version, about = "Геораспределённый S3 gateway")]
pub struct Cli {
	#[command(subcommand)]
	pub command: Command,
}

#[derive(clap::Subcommand, Debug)]
pub enum Command {
	#[command(about = "Запустить operations listener")]
	Serve {
		#[arg(long)]
		config: PathBuf,
		#[arg(long, help = "Только локальный runner: завершить процесс по EOF stdin")]
		lab_stdin_shutdown: bool,
	},
	#[command(about = "Применить миграции; до P02 команда недоступна")]
	Migrate {
		#[arg(long)]
		config: PathBuf,
	},
	#[command(about = "Создать первого администратора; до P03 команда недоступна")]
	BootstrapAdmin {
		#[arg(long)]
		config: PathBuf,
	},
	#[command(about = "Явно включить capture накопленной установки после остановки процессов")]
	BootstrapPeer {
		#[arg(long)]
		config: PathBuf,
	},
	#[command(about = "Включить инертное восстановление S3 в новой установке")]
	RecoverS3 {
		#[arg(long)]
		config: PathBuf,
	},
	#[command(about = "Подключить пустую площадку к выбранному донору без bootstrap-admin")]
	JoinPeer {
		#[arg(long)]
		config: PathBuf,
		#[arg(long)]
		donor_site: uuid::Uuid,
	},
}

impl Command {
	pub fn kind(&self) -> CommandKind {
		match self {
			Self::Serve { .. } => CommandKind::Serve,
			Self::Migrate { .. } => CommandKind::Migrate,
			Self::BootstrapAdmin { .. } => CommandKind::BootstrapAdmin,
			Self::BootstrapPeer { .. } => CommandKind::BootstrapPeer,
			Self::RecoverS3 { .. } => CommandKind::RecoverS3,
			Self::JoinPeer { .. } => CommandKind::JoinPeer,
		}
	}

	pub fn config_path(&self) -> &Path {
		match self {
			Self::Serve { config, .. }
			| Self::Migrate { config }
			| Self::BootstrapAdmin { config }
			| Self::BootstrapPeer { config }
			| Self::RecoverS3 { config }
			| Self::JoinPeer { config, .. } => config,
		}
	}
}
