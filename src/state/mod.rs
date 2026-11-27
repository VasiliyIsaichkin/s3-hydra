//! Локальная долговечность metadata. Этот модуль не подтверждает S3 ACK.
pub(crate) mod aliases;
pub mod auxiliary_receipts;
pub(crate) mod body_leases;
pub mod capabilities;
pub mod database;
pub mod instances;
pub mod jobs;
pub mod migrations;
pub mod native_receipts;
pub mod operations;
pub mod outbox;
pub mod projection;
mod projection_pool;
pub mod recovery;
pub(crate) mod topology;
pub mod types;
pub mod version_deletion;
pub mod versions;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum StateError {
	#[error("state_configuration: недопустимая конфигурация PostgreSQL/TLS")]
	Configuration,
	#[error("state_unavailable: PostgreSQL недоступен либо запрос отклонён")]
	Unavailable,
	#[error("state_query_rejected: SQLSTATE {0}")]
	Query(String),
	#[error("state_migration: схема или migration ledger несовместимы")]
	Migration,
	#[error("state_migration_sql: группа {version}, позиция {position}, SQLSTATE {code}")]
	MigrationSql { version: usize, position: u32, code: String },
	#[error("state_conflict: конфликт durable identity или revision")]
	Conflict,
	#[error("state_recovery_required: история PostgreSQL требует подтверждённого восстановления")]
	RecoveryRequired,
	#[error("PeerBootstrapRequired: peer требует новой установки или проверенного переноса состояния")]
	PeerBootstrapRequired,
	#[error("peer_rejected: {0}")]
	Peer(&'static str),
	#[error("state_stale_lease: lease истёк либо владелец сменился")]
	StaleLease,
	#[error("state_capability: требуемая возможность не доказана")]
	Capability,
	#[error("state_commit_unknown: исход COMMIT неизвестен; требуется durable lookup")]
	CommitUnknown,
}
// Не сохранять raw driver error: DETAIL может содержать secret/входные данные.
impl From<tokio_postgres::Error> for StateError {
	fn from(error: tokio_postgres::Error) -> Self {
		error.code().map_or(Self::Unavailable, |code| Self::Query(code.code().to_owned()))
	}
}
pub type Result<T> = std::result::Result<T, StateError>;

/// A lost commit reply is never converted to success. Resolve by immutable ID/digest.
pub async fn commit(tx: deadpool_postgres::Transaction<'_>) -> Result<()> {
	tx.commit().await.map_err(|_| StateError::CommitUnknown)
}
