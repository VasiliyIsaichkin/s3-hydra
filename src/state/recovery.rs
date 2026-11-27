use super::{Result, StateError};
use std::sync::{
	Arc,
	atomic::{AtomicBool, Ordering},
};
use uuid::Uuid;

/// The external operator declares history loss before returning traffic. PG alone cannot discover a missing tail.
#[derive(Clone)]
pub struct Guard {
	pub installation: Uuid,
	pub site: Uuid,
	pub epoch: i64,
	ready: Arc<AtomicBool>,
	native: Arc<AtomicBool>,
	joined: Arc<AtomicBool>,
}

impl Guard {
	pub fn new(installation: Uuid, site: Uuid, epoch: i64) -> Self {
		Self {
			installation,
			site,
			epoch,
			ready: Arc::new(AtomicBool::new(false)),
			native: Arc::new(AtomicBool::new(false)),
			joined: Arc::new(AtomicBool::new(false)),
		}
	}
	pub fn permits_background(&self) -> bool {
		self.ready.load(Ordering::Acquire)
	}
	pub fn permits_native_background(&self) -> bool {
		self.permits_background() && self.native.load(Ordering::Acquire)
	}
	pub fn permits_s3(&self) -> bool {
		self.permits_native_background() && self.joined.load(Ordering::Acquire)
	}
	pub fn observe(&self, ready: bool) -> Result<()> {
		self.ready.store(ready, Ordering::Release);
		if ready { Ok(()) } else { Err(StateError::RecoveryRequired) }
	}
	pub async fn configure(&self, pool: &crate::state::database::Pool, history_lost: bool) -> Result<()> {
		let client = pool.get().await.map_err(|_| StateError::Unavailable)?;
		// A stale configuration never lowers the epoch or clears an existing block.
		client.execute("UPDATE database_recovery SET epoch=GREATEST(epoch,$1),recovery_required=true,reason='external_history_loss',declared_at=clock_timestamp() WHERE singleton AND ($1>epoch OR ($2 AND NOT recovery_required))", &[&self.epoch, &history_lost]).await?;
		match self.check(&**client).await {
			Ok(()) | Err(StateError::RecoveryRequired) => Ok(()),
			Err(error) => Err(error),
		}
	}
	pub async fn check<C: tokio_postgres::GenericClient + Sync>(&self, client: &C) -> Result<()> {
		let row = client
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM runtime_state WHERE installation_id=$1 AND site_id=$2 AND epoch=$3 AND NOT recovery_required AND writer_ready),hydra.native_work_enabled(),NOT EXISTS(SELECT 1 FROM hydra.peer_join_state WHERE NOT completed)",
				&[&self.installation, &self.site, &self.epoch],
			)
			.await;
		match row {
			Ok(row) => {
				self.native.store(row.get(1), Ordering::Release);
				self.joined.store(row.get(2), Ordering::Release);
				self.observe(row.get(0))
			}
			Err(error) => {
				self.ready.store(false, Ordering::Release);
				Err(error.into())
			}
		}
	}
}
