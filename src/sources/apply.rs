//! Durable credential apply: a fixed source/config snapshot and target generation.
//! Only short PG transactions here; the regular source worker owns native I/O.
use super::{Error, Result};
use crate::management::Management;
use uuid::Uuid;

pub async fn pending(state: &Management) -> Result<()> {
	let c = state.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
	let ids = c
		.query(
			"SELECT id FROM credential_apply WHERE state='pending' ORDER BY polled_at,created_at,id LIMIT 16",
			&[],
		)
		.await?;
	drop(c);
	for row in ids {
		reconcile(state, row.get(0)).await?;
	}
	Ok(())
}

pub async fn reconcile(state: &Management, id: Uuid) -> Result<()> {
	let mut c = state.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
	let tx = c.transaction().await?;
	let current = tx.query_one("SELECT state FROM credential_apply WHERE id=$1 FOR UPDATE", &[&id]).await?;
	if current.get::<_, String>(0) != "pending" {
		return Ok(());
	}
	tx.execute("UPDATE credential_apply SET polled_at=clock_timestamp() WHERE id=$1", &[&id])
		.await?;
	// Lock source snapshots first, matching diagnostics' source -> credential order.
	let targets = tx.query("SELECT s.id,s.config_generation,s.credential_id,s.deleted,s.applied_config_generation,s.applied_credential_generation,t.config_generation,t.operation_id FROM credential_apply_target t JOIN source_connection s ON s.id=t.source_id WHERE t.apply_id=$1 ORDER BY s.id FOR SHARE OF s", &[&id]).await?;
	let r = tx.query_one("SELECT a.credential_id,a.target_generation,a.state,b.generation FROM credential_apply a JOIN backend_credential b ON b.profile_id=a.credential_id WHERE a.id=$1 FOR UPDATE OF a,b", &[&id]).await?;
	if r.get::<_, String>(2) != "pending" {
		return Ok(());
	}
	let credential: Uuid = r.get(0);
	let generation: i64 = r.get(1);
	let mut outcome = "succeeded";
	let mut unfinished = false;
	if r.get::<_, i64>(3) != generation {
		outcome = "failed";
	} else {
		for t in targets {
			let source: Uuid = t.get(0);
			let config: i64 = t.get(6);
			if t.get::<_, i64>(1) != config || t.get::<_, Uuid>(2) != credential || t.get::<_, bool>(3) {
				outcome = "failed";
				break;
			}
			if let Some(op) = t.get::<_, Option<Uuid>>(7) {
				let state: String = tx.query_one("SELECT state FROM source_operation WHERE id=$1", &[&op]).await?.get(0);
				if state == "running" {
					unfinished = true;
					if outcome == "succeeded" {
						outcome = "pending";
					}
				} else if state != "succeeded" || t.get::<_, Option<i64>>(4) != Some(config) || t.get::<_, Option<i64>>(5) != Some(generation) {
					outcome = "blocked";
				}
			} else {
				unfinished = true;
				if outcome == "succeeded" {
					outcome = "pending";
				}
				let busy: bool = tx
					.query_one(
						"SELECT EXISTS(SELECT 1 FROM source_operation WHERE source_id=$1 AND state='running' AND kind<>'source_attach')",
						&[&source],
					)
					.await?
					.get(0);
				if busy {
					continue;
				}
				let cleanup: bool = tx
					.query_one(
						"SELECT EXISTS(SELECT 1 FROM probe_run WHERE source_id=$1 AND cleanup_status<>'clean')",
						&[&source],
					)
					.await?
					.get(0);
				let op = Uuid::new_v4();
				tx.execute(
					"INSERT INTO source_operation(id,source_id,kind,state,started) VALUES($1,$2,'source_diagnostics','running',$3)",
					&[&op, &source, &cleanup],
				)
				.await?;
				// Cleanup-only operations cannot satisfy apply. Queue the actual
				// matrix on a later tick, after all pre-existing residue is gone.
				if !cleanup {
					tx.execute(
						"UPDATE credential_apply_target SET operation_id=$3 WHERE apply_id=$1 AND source_id=$2",
						&[&id, &source, &op],
					)
					.await?;
				}
			}
		}
	}
	if unfinished && outcome != "failed" {
		outcome = "pending";
	}
	if outcome != "pending" {
		tx.execute("UPDATE credential_apply SET state=$2 WHERE id=$1 AND state='pending'", &[&id, &outcome])
			.await?;
		tx.execute("UPDATE backend_credential SET apply_state=$3,applied_generation=CASE WHEN $3='applied' THEN $2 ELSE applied_generation END,public_revision=gen_random_uuid() WHERE profile_id=$1 AND generation=$2", &[&credential,&generation,&if outcome=="succeeded" {"applied"} else {outcome}]).await?;
	}
	tx.commit().await?;
	Ok(())
}
