use super::Result;
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(crate) async fn blocker(tx: &Transaction<'_>, bucket: Uuid, source: Option<Uuid>) -> Result<Option<String>> {
	Ok(tx
		.query_one("SELECT hydra.topology_retirement_blocker($1,$2)", &[&bucket, &source])
		.await?
		.get(0))
}

pub(crate) async fn disable_bindings(tx: &Transaction<'_>, bucket: Uuid, source: Option<Uuid>) -> Result<()> {
	tx.execute(
		"UPDATE bucket_source SET desired_enabled=false,applied_state='disabled',read_priority=NULL,public_revision=gen_random_uuid(),mode_epoch=mode_epoch+1
		WHERE bucket_id=$1 AND ($2::uuid IS NULL OR source_id=$2) AND desired_enabled",
		&[&bucket, &source],
	)
	.await?;
	Ok(())
}

pub(crate) async fn check_candidate(tx: &Transaction<'_>) -> Result<()> {
	if !tx.query_one("SELECT hydra.topology_candidate_safe()", &[]).await?.get::<_, bool>(0) {
		return Err(super::StateError::Peer("PENDING_TOPOLOGY_RETIREMENT"));
	}
	Ok(())
}
