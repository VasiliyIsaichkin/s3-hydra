//! Immutable local native intents/results. Restore changes metadata only and
//! never grants authorization, accepts a client part, or repeats a native call.
use super::{Result, StateError, database::Pool};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;
mod restore;

#[derive(Clone, Copy)]
pub struct Key {
	pub kind: &'static str,
	pub subject: Uuid,
	pub source: Uuid,
	pub ordinal: i64,
}

/// Acquire before object/session row locks, so cutover cannot invert lock order.
pub async fn guard(tx: &tokio_postgres::Transaction<'_>, expected: Option<i64>) -> Result<i64> {
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	let generation: i64 = tx.query_one("SELECT active_generation FROM hydra.projection_state", &[]).await?.get(0);
	let bound: i64 = tx.query_one("SELECT current_setting('hydra.projection_generation')::bigint", &[]).await?.get(0);
	if bound != generation || expected.is_some_and(|g| g != generation) {
		return Err(StateError::StaleLease);
	}
	Ok(generation)
}

pub async fn prepare(tx: &tokio_postgres::Transaction<'_>, key: Key, generation: i64, scope: &Value) -> Result<()> {
	if !matches!(key.kind, "create" | "part" | "abort" | "policy")
		|| key.ordinal < 0
		|| generation < 1
		|| serde_json::to_vec(scope).map_err(|_| StateError::Configuration)?.len() > 240 * 1024
	{
		return Err(StateError::Configuration);
	}
	let inserted=tx.query_opt("INSERT INTO hydra.native_aux_attempt(kind,subject_id,source_id,ordinal,generation,scope) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(kind,subject_id,source_id,ordinal) DO UPDATE SET scope=EXCLUDED.scope WHERE native_aux_attempt.generation=EXCLUDED.generation AND native_aux_attempt.scope=EXCLUDED.scope RETURNING subject_id", &[&key.kind,&key.subject,&key.source,&key.ordinal,&generation,scope]).await?;
	if inserted.is_none() {
		return Err(StateError::Conflict);
	}
	Ok(())
}

pub async fn record(pool: &Pool, key: Key, value: &Value) -> Result<()> {
	let bytes = serde_json::to_vec(value).map_err(|_| StateError::Configuration)?;
	if bytes.is_empty() || bytes.len() > 262144 {
		return Err(StateError::Peer("NATIVE_AUX_RECEIPT_SIZE"));
	}
	let hash = Sha256::digest(&bytes).to_vec();
	let db = pool.get().await?;
	let row=db.query_opt("INSERT INTO hydra.native_aux_receipt(kind,subject_id,source_id,ordinal,receipt,receipt_hash) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(kind,subject_id,source_id,ordinal) DO UPDATE SET restored_generation=native_aux_receipt.restored_generation WHERE native_aux_receipt.receipt=EXCLUDED.receipt AND native_aux_receipt.receipt_hash=EXCLUDED.receipt_hash RETURNING subject_id", &[&key.kind,&key.subject,&key.source,&key.ordinal,&bytes,&hash]).await?;
	if row.is_none() {
		return Err(StateError::Conflict);
	}
	Ok(())
}

pub async fn restore(pool: &Pool, limit: i64) -> Result<usize> {
	restore_with_context(pool, limit, None).await
}

pub async fn finalize_create(tx: &tokio_postgres::Transaction<'_>, key: Key, native: Option<&str>, phase: &str, error: Option<&str>) -> Result<bool> {
	if key.kind != "create" || key.ordinal != 0 {
		return Err(StateError::Configuration);
	}
	Ok(tx.execute("UPDATE multipart_source SET native_upload_id=COALESCE(native_upload_id,$3),state=$4,last_error=$5,updated_at=clock_timestamp() WHERE upload_id=$1 AND source_id=$2 AND generation=0 AND (native_upload_id IS NULL AND state IN ('create_dispatched','cleanup_unknown') OR native_upload_id IS NOT DISTINCT FROM $3::text AND state=$4 AND last_error IS NOT DISTINCT FROM $5::text)", &[&key.subject,&key.source,&native,&phase,&error]).await? == 1)
}

pub async fn finalize_part(tx: &tokio_postgres::Transaction<'_>, key: Key, phase: &str, etag: Option<&str>, error: Option<&str>) -> Result<bool> {
	if key.kind != "part" || key.ordinal != 0 {
		return Err(StateError::Configuration);
	}
	Ok(tx.execute("UPDATE multipart_part_native SET state=$3,native_etag=$4,last_error=$5,updated_at=clock_timestamp() WHERE write_id=$1 AND source_id=$2 AND (state IN ('prepared','dispatched','indeterminate') OR state=$3 AND native_etag IS NOT DISTINCT FROM $4::text AND last_error IS NOT DISTINCT FROM $5::text)", &[&key.subject,&key.source,&phase,&etag,&error]).await? == 1)
}

pub async fn restore_with_context(pool: &Pool, limit: i64, context: Option<crate::replication::journal::Context>) -> Result<usize> {
	if !(1..=4).contains(&limit) {
		return Err(StateError::Configuration);
	}
	let mut count = 0;
	for _ in 0..limit {
		match restore_one(pool, context).await? {
			None => break,
			Some(restored) => count += usize::from(restored),
		}
	}
	Ok(count)
}

// A capture locks projection facts. Release them before taking another native
// source row, matching foreground's source-before-fact order.
async fn restore_one(pool: &Pool, context: Option<crate::replication::journal::Context>) -> Result<Option<bool>> {
	let mut db = pool.get().await?;
	let generation = db.projection_generation().ok_or(StateError::Configuration)?;
	let tx = db.transaction().await?;
	guard(&tx, Some(generation)).await?;
	let row=tx.query_opt("SELECT r.kind,r.subject_id,r.source_id,r.ordinal,a.scope,r.receipt,r.receipt_hash FROM hydra.native_aux_receipt r JOIN hydra.native_aux_attempt a USING(kind,subject_id,source_id,ordinal) WHERE r.restored_generation IS DISTINCT FROM $1 AND r.next_restore_at<=clock_timestamp() ORDER BY r.next_restore_at,r.recorded_at,r.kind,r.subject_id,r.source_id,r.ordinal LIMIT 1 FOR UPDATE OF r SKIP LOCKED", &[&generation]).await?;
	let Some(row) = row else {
		tx.commit().await?;
		return Ok(None);
	};
	let bytes: Vec<u8> = row.get(5);
	if Sha256::digest(&bytes).to_vec() != row.get::<_, Vec<u8>>(6) {
		return Err(StateError::Peer("NATIVE_AUX_RECEIPT_HASH"));
	}
	let value: Value = serde_json::from_slice(&bytes).map_err(|_| StateError::Peer("NATIVE_AUX_RECEIPT_FORMAT"))?;
	let kind: String = row.get(0);
	let restored = restore::one(&tx, &kind, row.get(1), row.get(2), row.get(3), &row.get::<_, Value>(4), &value).await?;
	if restored {
		if let Some(context) = context {
			let scope: Value = row.get(4);
			if matches!(kind.as_str(), "create" | "part" | "abort") {
				let upload = if kind == "part" {
					scope["upload"]
						.as_str()
						.and_then(|s| Uuid::parse_str(s).ok())
						.ok_or(StateError::Peer("NATIVE_AUX_SCOPE"))?
				} else {
					row.get(1)
				};
				if crate::replication::multipart_owner::permits(&*tx, upload, true).await? {
					crate::replication::capture_multipart::session(&tx, context, upload).await?;
				}
			}
		}
		tx.execute(
			"UPDATE hydra.native_aux_receipt SET restored_generation=$5 WHERE kind=$1 AND subject_id=$2 AND source_id=$3 AND ordinal=$4",
			&[&kind, &row.get::<_, Uuid>(1), &row.get::<_, Uuid>(2), &row.get::<_, i64>(3), &generation],
		)
		.await?;
	} else {
		tx.execute("UPDATE hydra.native_aux_receipt SET next_restore_at=clock_timestamp()+interval '30 seconds' WHERE kind=$1 AND subject_id=$2 AND source_id=$3 AND ordinal=$4", &[&kind,&row.get::<_,Uuid>(1),&row.get::<_,Uuid>(2),&row.get::<_,i64>(3)]).await?;
	}
	super::commit(tx).await?;
	Ok(Some(restored))
}
