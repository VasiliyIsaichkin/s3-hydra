use crate::state::{Result, StateError, database::Pool};
use sha2::{Digest, Sha256};
use uuid::Uuid;
pub struct Enqueue {
	pub id: Uuid,
	pub local: Uuid,
	pub remote: Option<Uuid>,
	pub kind: String,
	pub expected_generation: i64,
	pub decision_generation: i64,
	pub body: serde_json::Value,
}
pub struct Lease {
	pub id: Uuid,
	pub worker: Uuid,
	pub token: i64,
	pub phase: String,
	pub kind: String,
	pub remote: Option<Uuid>,
	pub expected_generation: i64,
	pub decision_generation: i64,
	pub body: serde_json::Value,
	pub progress: serde_json::Value,
}
pub async fn enqueue(pool: &Pool, request: &Enqueue) -> Result<Uuid> {
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	let id = enqueue_in(&tx, request).await?;
	tx.commit().await?;
	Ok(id)
}
pub async fn enqueue_in(tx: &tokio_postgres::Transaction<'_>, r: &Enqueue) -> Result<Uuid> {
	if r.id.is_nil()
		|| r.local.is_nil()
		|| r.expected_generation < 1
		|| r.decision_generation < 1
		|| r.remote == Some(r.local)
		|| !matches!(
			r.kind.as_str(),
			"snapshot_export"
				| "journal_export"
				| "rejoin_journal"
				| "rejoin_snapshot"
				| "bootstrap"
				| "replacement"
				| "s3_preview"
				| "s3_apply" | "compaction"
		) || !r.body.is_object()
	{
		return Err(StateError::Configuration);
	}
	let bytes =
		serde_json::to_vec(&(&r.local, &r.remote, &r.kind, r.expected_generation, r.decision_generation, &r.body)).map_err(|_| StateError::Configuration)?;
	if bytes.len() > 8192 {
		return Err(StateError::Peer("RECOVERY_REQUEST_LIMIT"));
	}
	let hash = Sha256::digest(&bytes).to_vec();
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	tx.query_one("SELECT pg_advisory_xact_lock(3829910792)", &[]).await?;
	if !r.kind.starts_with("s3_") && !tx.query_one("SELECT hydra.native_work_enabled()", &[]).await?.get::<_, bool>(0) {
		return Err(StateError::Peer("S3_RECONSTRUCTION_INERT"));
	}
	if matches!(r.kind.as_str(), "rejoin_snapshot" | "rejoin_journal")
		&& tx
			.query_one("SELECT EXISTS(SELECT 1 FROM hydra.peer_bootstrap_state WHERE phase<>'complete')", &[])
			.await?
			.get::<_, bool>(0)
	{
		return Err(StateError::Peer("PEER_BOOTSTRAP_BASELINE_PENDING"));
	}
	if let Some(old) = tx.query_opt("SELECT request_hash FROM hydra.recovery_operation WHERE id=$1", &[&r.id]).await? {
		return if old.get::<_, Vec<u8>>(0) == hash {
			Ok(r.id)
		} else {
			Err(StateError::Conflict)
		};
	}
	let current: i64 = tx
		.query_one("SELECT active_generation FROM hydra.projection_state WHERE singleton", &[])
		.await?
		.get(0);
	if current != r.expected_generation {
		return Err(StateError::Conflict);
	}
	if let Some(remote) = r.remote
		&& !tx
			.query_one("SELECT EXISTS(SELECT 1 FROM site WHERE id=$1 AND NOT deleted)", &[&remote])
			.await?
			.get::<_, bool>(0)
	{
		return Err(StateError::Peer("RECOVERY_PEER_RETIRED"));
	}
	if matches!(r.kind.as_str(),"rejoin_snapshot"|"rejoin_journal") && tx.query_one("SELECT EXISTS(SELECT 1 FROM hydra.recovery_operation WHERE local_site=$1 AND kind IN ('rejoin_snapshot','rejoin_journal') AND phase NOT IN ('complete','failed'))", &[&r.local]).await?.get::<_,bool>(0) {
		return Err(StateError::Peer("RECOVERY_RESOURCE_BUSY"));
	}
	tx.execute("INSERT INTO hydra.recovery_operation(id,local_site,remote_site,kind,expected_generation,decision_generation,request_body,request_hash) VALUES($1,$2,$3,$4,$5,$6,$7,$8)",&[&r.id,&r.local,&r.remote,&r.kind,&r.expected_generation,&r.decision_generation,&r.body,&hash]).await?;
	if matches!(r.kind.as_str(), "rejoin_snapshot" | "rejoin_journal")
		|| matches!(r.kind.as_str(), "snapshot_export" | "journal_export") && r.body["peerRequest"] == true
	{
		super::decision::capture(tx, r.id, r.remote.ok_or(StateError::Configuration)?).await?;
	}
	tx.execute("SELECT pg_notify('hydra_recovery','')", &[]).await?;
	Ok(r.id)
}
pub async fn claim(pool: &Pool, worker: Uuid) -> Result<Option<Lease>> {
	let db = pool.get().await?;
	let row=db.query_opt("WITH candidate AS (SELECT id FROM hydra.recovery_operation WHERE phase NOT IN ('complete','failed') AND next_attempt_at<=clock_timestamp() AND (lease_until IS NULL OR lease_until<=clock_timestamp()) ORDER BY next_attempt_at,id FOR UPDATE SKIP LOCKED LIMIT 1) UPDATE hydra.recovery_operation o SET owner_instance=$1,lease_token=lease_token+1,lease_until=clock_timestamp()+interval '30 seconds' FROM candidate c WHERE o.id=c.id RETURNING o.id,o.kind,o.phase,o.remote_site,o.expected_generation,o.decision_generation,o.request_body,o.lease_token,o.progress",&[&worker]).await?;
	Ok(row.map(|r| Lease {
		id: r.get(0),
		kind: r.get(1),
		phase: r.get(2),
		remote: r.get(3),
		expected_generation: r.get(4),
		decision_generation: r.get(5),
		body: r.get(6),
		token: r.get(7),
		worker,
		progress: r.get(8),
	}))
}
pub async fn advance(pool: &Pool, lease: &Lease, phase: &str, progress: &serde_json::Value) -> Result<()> {
	if !matches!(
		phase,
		"queued"
			| "prepare"
			| "offer" | "export"
			| "transfer"
			| "verify"
			| "overlay"
			| "catchup"
			| "switch"
			| "reconcile"
			| "checkpoint"
			| "complete"
			| "blocked"
			| "failed"
	) || !progress.is_object()
		|| serde_json::to_vec(progress).map_err(|_| StateError::Configuration)?.len() > 8192
	{
		return Err(StateError::Configuration);
	}
	let db = pool.get().await?;
	if db.execute("UPDATE hydra.recovery_operation SET phase=$4,progress=$5,safe_error=NULL,revision=gen_random_uuid(),updated_at=clock_timestamp(),lease_until=CASE WHEN $4 IN ('complete','failed') THEN NULL ELSE clock_timestamp()+interval '30 seconds' END WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp()",&[&lease.id,&lease.worker,&lease.token,&phase,&progress]).await?!=1{return Err(StateError::StaleLease)}
	Ok(())
}
pub async fn renew(pool: &Pool, lease: &Lease) -> Result<()> {
	let db = pool.get().await?;
	if db.execute("UPDATE hydra.recovery_operation SET lease_until=clock_timestamp()+interval '30 seconds' WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND phase NOT IN ('complete','failed')",&[&lease.id,&lease.worker,&lease.token]).await?!=1{return Err(StateError::StaleLease)}
	Ok(())
}
pub async fn release(pool: &Pool, lease: &Lease) -> Result<()> {
	let db = pool.get().await?;
	if db.execute("UPDATE hydra.recovery_operation SET owner_instance=NULL,lease_until=NULL,next_attempt_at=clock_timestamp(),safe_error=NULL WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND phase NOT IN ('complete','failed')", &[&lease.id,&lease.worker,&lease.token]).await? != 1 {
		return Err(StateError::StaleLease);
	}
	Ok(())
}
pub async fn next_delay(pool: &Pool) -> Result<std::time::Duration> {
	let db = pool.get().await?;
	let milliseconds:Option<i64>=db.query_one("SELECT (extract(epoch FROM min(GREATEST(next_attempt_at,COALESCE(lease_until,next_attempt_at)))-clock_timestamp())*1000)::bigint FROM hydra.recovery_operation WHERE phase NOT IN ('complete','failed')", &[]).await?.get(0);
	Ok(std::time::Duration::from_millis(milliseconds.unwrap_or(30000).clamp(100, 30000) as u64))
}

pub(super) async fn fail(pool: &Pool, lease: &Lease, code: &str) -> Result<()> {
	let mut db = pool.get().await?;
	let tx = db.transaction().await?;
	tx.query_one("SELECT hydra.management_guard()", &[]).await?;
	let n=tx.execute("UPDATE hydra.recovery_operation SET phase='failed',safe_error=$4,lease_until=NULL,revision=gen_random_uuid(),updated_at=clock_timestamp() WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND phase NOT IN ('complete','failed')", &[&lease.id,&lease.worker,&lease.token,&code]).await?;
	if n != 1 {
		return Err(StateError::StaleLease);
	}
	let preview = match lease.kind.as_str() {
		"s3_preview" => Some(lease.id),
		"s3_apply" => lease.body["previewId"].as_str().and_then(|v| Uuid::parse_str(v).ok()),
		_ => None,
	};
	if let Some(preview) = preview {
		tx.execute(
			"UPDATE hydra.s3_recovery_preview SET state='stale',safe_error=$2,revision=gen_random_uuid() WHERE id=$1 AND state NOT IN ('applied','stale')",
			&[&preview, &code],
		)
		.await?;
	}
	if matches!(lease.kind.as_str(), "rejoin_snapshot" | "rejoin_journal")
		&& let Some(remote) = lease.remote
	{
		tx.execute("UPDATE peer_state SET mode='manual_rejoin_required',gate_reason=$2,gate_revision=gate_revision+1 WHERE remote_site_id=$1 AND mode<>'manual_rejoin_required'", &[&remote,&code]).await?;
	}
	tx.commit().await?;
	Ok(())
}
pub async fn defer(pool: &Pool, lease: &Lease, error: &str, delay: std::time::Duration) -> Result<()> {
	if error.len() > 80 || !error.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_') || delay.as_secs() > 3600 {
		return Err(StateError::Configuration);
	}
	let db = pool.get().await?;
	if db.execute("UPDATE hydra.recovery_operation SET safe_error=$4,owner_instance=NULL,lease_until=NULL,next_attempt_at=clock_timestamp()+($5::bigint*interval '1 millisecond') WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND phase NOT IN ('complete','failed')",&[&lease.id,&lease.worker,&lease.token,&error,&(delay.as_millis() as i64)]).await?!=1{return Err(StateError::StaleLease)}
	Ok(())
}
