use super::{Result, StateError, types::JobLease};
use crate::state::database::Pool;
use uuid::Uuid;

/// Copy existence can settle an unclaimed replication obligation. Native current
/// selection requires the exact claimed job/token and preserves later wakeups.
pub async fn receipt(tx: &tokio_postgres::Transaction<'_>, attempt: Uuid, revision: Uuid, source: Uuid, kind: &str) -> Result<()> {
	let valid:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE m.id=$1 AND o.result_revision_id=$2 AND m.source_id=$3 AND m.request_phase='completed' AND m.verification_state='verified')",&[&attempt,&revision,&source]).await?.get(0);
	if !valid {
		return Err(StateError::Conflict);
	}
	tx.execute("UPDATE repair_job SET state='complete',lease_owner=NULL,lease_until=NULL,blocked_reason=NULL WHERE revision_id=$1 AND destination_source_id=$2 AND kind=$3 AND state IN ('ready','blocked')",&[&revision,&source,&kind]).await?;
	tx.execute("UPDATE repair_job j SET state=CASE WHEN j.recheck_requested THEN 'ready' ELSE 'complete' END,blocked_reason=CASE WHEN j.recheck_requested THEN 'late_publication_recheck' END,next_attempt_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL FROM mutation_attempt m WHERE m.id=$1 AND m.repair_job_id=j.id AND m.repair_job_token=j.lease_token AND m.worker_owner=j.lease_owner AND j.revision_id=$2 AND j.destination_source_id=$3 AND j.kind IN ($4,'select_current') AND j.state='leased' AND j.lease_until>clock_timestamp()",&[&attempt,&revision,&source,&kind]).await?;
	Ok(())
}

pub async fn claim(pool: &Pool, owner: Uuid, lease_ms: i64) -> Result<Option<JobLease>> {
	if !(1..=60_000).contains(&lease_ms) {
		return Err(StateError::Configuration);
	}
	let mut client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = client.transaction().await?;
	let row=tx.query_opt("WITH candidate AS (SELECT id FROM repair_job WHERE (state='ready' AND next_attempt_at<=clock_timestamp()) OR (state='leased' AND lease_until<=clock_timestamp()) ORDER BY next_attempt_at,id FOR UPDATE SKIP LOCKED LIMIT 1) UPDATE repair_job j SET state='leased',lease_owner=$1,lease_token=j.lease_token+1,lease_until=clock_timestamp()+($2::bigint*interval '1 millisecond'),attempt_count=j.attempt_count+1,recheck_requested=false FROM candidate c WHERE j.id=c.id RETURNING j.id,j.lease_token::bigint,j.attempt_count::bigint", &[&owner,&lease_ms]).await?;
	let result = row.map(|r| JobLease {
		id: r.get(0),
		owner,
		token: r.get(1),
		attempt: r.get(2),
	});
	tx.commit().await.map_err(|_| StateError::CommitUnknown)?;
	Ok(result)
}
// A retry releases ownership without asserting a native outcome.
pub async fn retry(pool: &Pool, lease: &JobLease, delay_ms: i64) -> Result<()> {
	if !(0..=86_400_000).contains(&delay_ms) {
		return Err(StateError::Configuration);
	}
	let client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let changed=client.execute("UPDATE repair_job SET state='ready',next_attempt_at=clock_timestamp()+($4::bigint*interval '1 millisecond'),lease_until=NULL,lease_owner=NULL WHERE id=$1 AND lease_owner=$2 AND lease_token=$3 AND state='leased' AND lease_until>clock_timestamp()", &[&lease.id,&lease.owner,&lease.token,&delay_ms]).await?;
	if changed == 0 {
		return Err(StateError::StaleLease);
	}
	Ok(())
}
