use super::{Error, Result};
use crate::management::Management;
use serde_json::{Value, json};
use uuid::Uuid;
static DIAGNOSTIC_BUDGET: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

// This connection owns a session advisory lock, not a transaction or S3 fencing.
// Taking it out of the pool ensures cancellation closes the session and releases
// the lock; an accidentally pooled locked connection can never block recovery.
pub struct SourceLock {
	_connection: deadpool_postgres::ClientWrapper,
	_permit: tokio::sync::SemaphorePermit<'static>,
}
impl SourceLock {
	pub async fn acquire(state: &Management, source: Uuid) -> Result<Self> {
		let permit = DIAGNOSTIC_BUDGET.try_acquire().map_err(|_| Error::local("SourceDiagnosticBusy"))?;
		let client = state.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
		let owned = client.into_owned();
		if !owned
			.query_one("SELECT pg_try_advisory_lock(hashtextextended($1,407))", &[&source.to_string()])
			.await?
			.get::<_, bool>(0)
		{
			return Err(Error::local("SourceDiagnosticBusy"));
		}
		Ok(Self {
			_connection: owned,
			_permit: permit,
		})
	}
}
pub async fn operation(state: &Management, source: Uuid, id: Uuid) -> Result<()> {
	if !state.recovery.permits_native_background() {
		return Ok(());
	}
	let _lock = SourceLock::acquire(state, source).await?;
	let client = state.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
	if !client.query_one("SELECT hydra.native_work_enabled()", &[]).await?.get::<_, bool>(0) {
		return Ok(());
	}
	let row = client
		.query_one(
			"SELECT state,started,report FROM source_operation WHERE id=$1 AND source_id=$2",
			&[&id, &source],
		)
		.await?;
	if row.get::<_, String>(0) != "running" {
		return Ok(());
	}
	let started: bool = row.get(1);
	let prior: Option<Value> = row.get(2);
	client.execute("UPDATE source_operation SET started=true WHERE id=$1", &[&id]).await?;
	drop(client);
	let report = if started {
		let client = state.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
		let runs = client
			.query(
				"SELECT id FROM probe_run WHERE source_id=$1 AND cleanup_status<>'clean' ORDER BY id",
				&[&source],
			)
			.await?;
		drop(client);
		let mut reports = vec![];
		for run in runs {
			reports.push(super::service::diagnose_inner(state, source, Some(run.get(0)), None).await?);
		}
		let clean = reports.iter().all(|r| r["cleanup"] == "clean");
		json!({"status":"FAIL","scope":"recovery","code":"DiagnosticInterrupted","diagnosticReport":prior.as_ref().map(|p|p.get("diagnosticReport").unwrap_or(p)),"cleanup":if clean{"clean"}else{"pending"},"recoveredRuns":reports})
	} else {
		match tokio::time::timeout(
			std::time::Duration::from_secs(900),
			Box::pin(super::service::diagnose_inner(state, source, None, Some(id))),
		)
		.await
		{
			Ok(result) => result.unwrap_or_else(|e| json!({"status":"FAIL","code":e.code,"state":e.state,"cleanup":"pending"})),
			Err(_) => return Err(Error::local("DiagnosticBudgetExceeded")),
		}
	};
	finalize(state, id, &report).await
}
pub async fn finalize(state: &Management, id: Uuid, report: &Value) -> Result<()> {
	state
		.pool
		.get()
		.await
		.map_err(|_| Error::local("JournalUnavailable"))?
		.execute(
			"UPDATE source_operation SET state=$2,report=$3 WHERE id=$1 AND state='running'",
			&[
				&id,
				&if report["cleanup"] == "pending" {
					"running"
				} else if report["status"] == "PASS" {
					"succeeded"
				} else {
					"blocked"
				},
				report,
			],
		)
		.await?;
	Ok(())
}
pub async fn pending(state: &Management) -> Result<()> {
	if !state.recovery.permits_native_background() {
		return Ok(());
	}
	let Some(_admission) = state.lifecycle.admit() else {
		return Ok(());
	};
	super::apply::pending(state).await?;
	let client = state.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
	let rows=client.query("SELECT id,source_id FROM source_operation WHERE state='running' AND kind IN ('source_create','source_update','source_diagnostics') AND next_attempt_at<=clock_timestamp() ORDER BY next_attempt_at,created_at,id LIMIT 16",&[]).await?;
	drop(client);
	let mut first_error = None;
	for row in rows {
		if let Err(error) = attempt_due(state, row.get(1), row.get(0)).await
			&& error.code != "SourceDiagnosticBusy"
			&& first_error.is_none()
		{
			first_error = Some(error);
		}
	}
	super::apply::pending(state).await?;
	first_error.map_or(Ok(()), Err)
}
async fn attempt_due(state: &Management, source: Uuid, id: Uuid) -> Result<()> {
	let client = state.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
	// Schedule before work: even a crash or failed error UPDATE cannot pin the
	// oldest LIMIT batch. This is a short scheduling CAS, not S3 fencing.
	let claimed=client.execute("UPDATE source_operation SET next_attempt_at=clock_timestamp()+(LEAST(300,5*power(2,LEAST(retry_count,6))) * interval '1 second'),retry_count=LEAST(retry_count,30)+1 WHERE id=$1 AND state='running' AND next_attempt_at<=clock_timestamp()",&[&id]).await?;
	drop(client);
	if claimed == 0 {
		return Ok(());
	}
	if let Err(error) = operation(state, source, id).await {
		state
			.pool
			.get()
			.await
			.map_err(|_| Error::local("JournalUnavailable"))?
			.execute(
				"UPDATE source_operation SET last_error_code=$2 WHERE id=$1 AND state='running'",
				&[&id, &error.code],
			)
			.await?;
		return Err(error);
	}
	Ok(())
}
