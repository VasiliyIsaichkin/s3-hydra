//! Native success is durable independently of the replaceable projection.
//! Recovery only restores metadata; it never repeats the S3 mutation.
use super::{Result, StateError, database::Pool};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[doc(hidden)]
pub async fn finalize_transport(
	tx: &tokio_postgres::Transaction<'_>,
	attempt: Uuid,
	operation: Uuid,
	dispatch: i64,
	receipt: &Value,
	checksum: &Option<Value>,
) -> Result<bool> {
	let changed=tx.execute("UPDATE mutation_attempt SET native_result=$3,native_checksum=$5,verification_state='multipart_transport',updated_at=clock_timestamp() WHERE id=$1 AND operation_id=$2 AND dispatch_token=$4 AND request_phase='publish_dispatched' AND native_result IS NULL",&[&attempt,&operation,receipt,&dispatch,checksum]).await?;
	if changed == 1 {
		return Ok(true);
	}
	Ok(tx.query_opt("SELECT id FROM mutation_attempt WHERE id=$1 AND operation_id=$2 AND dispatch_token=$4 AND request_phase='publish_dispatched' AND verification_state='multipart_transport' AND native_result=$3 AND native_checksum IS NOT DISTINCT FROM $5 FOR UPDATE", &[&attempt,&operation,receipt,&dispatch,checksum]).await?.is_some())
}

pub async fn restore(pool: &Pool, limit: i64) -> Result<usize> {
	if !(1..=4).contains(&limit) {
		return Err(StateError::Configuration);
	}
	let mut db = pool.get().await?;
	let generation = db.projection_generation().ok_or(StateError::Configuration)?;
	let tx = db.transaction().await?;
	let rows=tx.query("SELECT r.attempt_id,r.stage,r.receipt,r.receipt_hash,m.request_phase FROM hydra.native_response_receipt r JOIN mutation_attempt m ON m.id=r.attempt_id AND m.operation_id=r.operation_id AND m.source_id=r.source_id AND m.projection_generation=r.generation WHERE r.restored_generation IS DISTINCT FROM $1 AND m.request_phase IN ('publish_dispatched','native_completed','completed') ORDER BY r.recorded_at,CASE WHEN r.stage='multipart_transport' THEN 1 ELSE 0 END,r.attempt_id LIMIT $2 FOR UPDATE OF r,m SKIP LOCKED", &[&generation,&limit]).await?;
	let count = rows.len();
	for row in rows {
		let attempt: Uuid = row.get(0);
		let stage: String = row.get(1);
		let bytes: Vec<u8> = row.get(2);
		if Sha256::digest(&bytes).to_vec() != row.get::<_, Vec<u8>>(3) {
			return Err(StateError::Peer("NATIVE_RECEIPT_HASH"));
		}
		let value: Value = serde_json::from_slice(&bytes).map_err(|_| StateError::Peer("NATIVE_RECEIPT_FORMAT"))?;
		if row.get::<_, String>(4) == "publish_dispatched" {
			match stage.as_str() {
				"multipart_transport" => {
					let checksum = value.get("nativeChecksum").cloned().filter(|v| !v.is_null());
					tx.execute("UPDATE mutation_attempt SET native_result=$2,native_checksum=$3,verification_state='multipart_transport',updated_at=clock_timestamp() WHERE id=$1 AND native_result IS NULL", &[&attempt,&value["receipt"],&checksum]).await?;
				}
				"put" | "delete" => {
					tx.execute("UPDATE mutation_attempt SET native_result=$2,request_phase='native_completed',verification_state=CASE WHEN expected_native_state->>'noNativeTarget'='true' THEN 'completed_local_absence' ELSE 'completed_transport' END,updated_at=clock_timestamp() WHERE id=$1", &[&attempt,&value]).await?;
				}
				_ => return Err(StateError::Peer("NATIVE_RECEIPT_STAGE")),
			}
		}
		tx.execute(
			"UPDATE hydra.native_response_receipt SET restored_generation=$3 WHERE attempt_id=$1 AND stage=$2",
			&[&attempt, &stage, &generation],
		)
		.await?;
	}
	super::commit(tx).await?;
	Ok(count)
}

pub async fn record(pool: &Pool, attempt: Uuid, operation: Uuid, source: Uuid, stage: &str, value: &Value) -> Result<()> {
	if !matches!(stage, "put" | "delete" | "multipart_transport") {
		return Err(StateError::Configuration);
	}
	let bytes = serde_json::to_vec(value).map_err(|_| StateError::Configuration)?;
	if bytes.is_empty() || bytes.len() > 262144 {
		return Err(StateError::Peer("NATIVE_RECEIPT_SIZE"));
	}
	let hash = Sha256::digest(&bytes).to_vec();
	let db = pool.get().await?;
	let row = db
		.query_opt(
			"SELECT projection_generation,operation_id,source_id,expected_native_state FROM mutation_attempt WHERE id=$1",
			&[&attempt],
		)
		.await?
		.ok_or(StateError::Conflict)?;
	if row.get::<_, Uuid>(1) != operation || row.get::<_, Uuid>(2) != source {
		return Err(StateError::Conflict);
	}
	if stage == "put" {
		let expected: Value = row.get(3);
		let facts = &value["facts"];
		for field in ["size", "sha256", "etag", "properties"] {
			if expected[field] != facts[field] || facts[field].is_null() {
				return Err(StateError::Conflict);
			}
		}
	}
	let generation: i64 = row.get(0);
	db.execute("INSERT INTO hydra.native_response_receipt(attempt_id,operation_id,source_id,generation,stage,receipt_hash,receipt) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING", &[&attempt,&operation,&source,&generation,&stage,&hash,&bytes]).await?;
	let old=db.query_one("SELECT operation_id=$2 AND source_id=$3 AND generation=$4 AND receipt_hash=$6 AND receipt=$7 FROM hydra.native_response_receipt WHERE attempt_id=$1 AND stage=$5", &[&attempt,&operation,&source,&generation,&stage,&hash,&bytes]).await?;
	if !old.get::<_, bool>(0) {
		return Err(StateError::Conflict);
	}
	Ok(())
}
