//! Site projection recovery. Object bodies never enter this module.
use super::{Result, StateError, database::Pool};
use uuid::Uuid;
mod copy;

#[derive(Clone)]
pub struct Candidate {
	pub generation: i64,
	pub source_generation: i64,
	pub operation: Uuid,
	pub worker: Uuid,
	pub token: i64,
	pub slot: i16,
}
impl Candidate {
	pub async fn begin(pool: &Pool, expected: i64, operation: Uuid, worker: Uuid) -> Result<Self> {
		let db = pool.get().await?;
		let generation: i64 = db
			.query_one("SELECT hydra.hydra_begin_projection($1,$2,$3)", &[&expected, &operation, &worker])
			.await?
			.get(0);
		let row = db
			.query_one("SELECT slot,lease_token FROM hydra.projection_generation WHERE generation=$1", &[&generation])
			.await?;
		Ok(Self {
			generation,
			source_generation: expected,
			operation,
			worker,
			token: row.get(1),
			slot: row.get(0),
		})
	}
	pub fn pool(&self, pool: &Pool) -> Pool {
		pool.for_projection(self.generation, self.operation, self.worker, self.token)
	}
	pub async fn clone_local(&self, pool: &Pool) -> Result<()> {
		tokio::time::timeout(std::time::Duration::from_secs(600), copy::local(self, pool))
			.await
			.map_err(|_| StateError::Peer("PROJECTION_CLONE_TIMEOUT"))?
	}
	pub async fn catch_up(&self, pool: &Pool) -> Result<usize> {
		let db = self.pool(pool).get().await?;
		let mut total = 0;
		for _ in 0..64 {
			self.renew(&db).await?;
			let n: i64 = db
				.query_one(
					"SELECT hydra.hydra_apply_projection_delta($1,$2,$3,$4,4096)",
					&[&self.generation, &self.operation, &self.worker, &self.token],
				)
				.await?
				.get(0);
			total += usize::try_from(n).map_err(|_| StateError::Conflict)?;
			if n == 0 {
				break;
			}
		}
		Ok(total)
	}
	pub async fn activate(&self, pool: &Pool) -> Result<()> {
		if self.active(pool).await? {
			return Ok(());
		}
		let result = async {
			let db = self.pool(pool).get().await?;
			self.renew(&db).await?;
			db.query_one(
				"SELECT hydra.hydra_activate_projection($1,$2,$3,$4)",
				&[&self.generation, &self.operation, &self.worker, &self.token],
			)
			.await?;
			Ok(())
		}
		.await;
		match result {
			Ok(()) => Ok(()),
			Err(error) => match self.active(pool).await {
				Ok(true) => Ok(()),
				Ok(false) => Err(error),
				Err(_) => Err(StateError::CommitUnknown),
			},
		}
	}
	async fn active(&self, pool: &Pool) -> Result<bool> {
		Ok(pool.get().await?.query_one("SELECT EXISTS(SELECT 1 FROM hydra.projection_generation g JOIN hydra.projection_fork f USING(generation) JOIN hydra.projection_state s ON s.active_generation=g.generation WHERE g.generation=$1 AND g.recovery_operation_id=$2 AND f.source_generation=$3 AND f.phase='complete' AND g.state='active')", &[&self.generation,&self.operation,&self.source_generation]).await?.get(0))
	}
	pub(crate) async fn renew(&self, db: &super::database::Client) -> Result<()> {
		if db.execute("UPDATE hydra.projection_generation SET lease_until=clock_timestamp()+interval '30 seconds' WHERE generation=$1 AND recovery_operation_id=$2 AND owner_instance=$3 AND lease_token=$4 AND state='building' AND lease_until>clock_timestamp()", &[&self.generation,&self.operation,&self.worker,&self.token]).await?!=1 {
			return Err(StateError::StaleLease);
		}
		Ok(())
	}
}
