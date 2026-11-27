use super::{
	operations::{self, Lease},
	worker::Worker,
};
use crate::state::{Result, StateError, projection::Candidate};
use uuid::Uuid;

pub(super) async fn step(worker: &Worker, lease: &Lease) -> Result<()> {
	let pool = &worker.management.recovery_pool;
	let context = worker.management.peer_context.ok_or(StateError::PeerBootstrapRequired)?;
	let imported = lease.progress["importId"]
		.as_str()
		.and_then(|v| Uuid::parse_str(v).ok())
		.ok_or(StateError::Peer("RECOVERY_IMPORT_REQUIRED"))?;
	let candidate = Candidate::begin(pool, lease.expected_generation, lease.id, lease.worker).await?;
	let cloning: bool = pool
		.get()
		.await?
		.query_one(
			"SELECT phase='cloning' FROM hydra.projection_fork WHERE generation=$1",
			&[&candidate.generation],
		)
		.await?
		.get(0);
	if cloning {
		candidate.clone_local(pool).await?;
	}
	super::merge::prepare(pool, context, &worker.management.keyring, &candidate, imported).await?;
	super::frontier::install(pool, context, &candidate, imported).await?;
	let mut progress = lease.progress.clone();
	progress["candidateGeneration"] = serde_json::json!(candidate.generation.to_string());
	operations::advance(pool, lease, "catchup", &progress).await?;
	operations::release(pool, lease).await
}
