use super::{Result, StateError};
use uuid::Uuid;

pub async fn register(pool: &crate::state::database::Pool, site: Uuid, instance: Uuid) -> Result<()> {
	let db = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let inserted = db
		.execute(
			"INSERT INTO instance_runtime(instance_id,site_id,heartbeat_until) VALUES($1,$2,clock_timestamp()+interval '15 seconds') ON CONFLICT DO NOTHING",
			&[&instance, &site],
		)
		.await?;
	if inserted != 1 {
		return Err(StateError::Conflict);
	}
	Ok(())
}
pub async fn heartbeat(pool: &crate::state::database::Pool, site: Uuid, instance: Uuid) -> Result<()> {
	let db = pool.get().await.map_err(|_| StateError::Unavailable)?;
	if db
		.execute(
			"UPDATE instance_runtime SET heartbeat_until=clock_timestamp()+interval '15 seconds' WHERE instance_id=$1 AND site_id=$2",
			&[&instance, &site],
		)
		.await?
		!= 1
	{
		return Err(StateError::Conflict);
	}
	Ok(())
}
pub async fn stop(pool: &crate::state::database::Pool, site: Uuid, instance: Uuid) -> Result<()> {
	pool.get()
		.await
		.map_err(|_| StateError::Unavailable)?
		.execute(
			"UPDATE instance_runtime SET heartbeat_until=clock_timestamp() WHERE instance_id=$1 AND site_id=$2",
			&[&instance, &site],
		)
		.await?;
	Ok(())
}
