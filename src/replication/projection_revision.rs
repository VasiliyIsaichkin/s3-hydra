//! Local ETags describe the complete effective representation. Policy identities
//! are portable, because they also coordinate the distributed native barrier.
use crate::state::{Result, StateError};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub async fn policy(tx: &Transaction<'_>, bucket: Uuid, local_capture: bool) -> Result<()> {
	let row=tx.query_one("SELECT COALESCE(jsonb_object_agg(field_path,value),'{}') FROM config_register WHERE entity_type='policies' AND entity_id=$1 AND field_path IN ('conflict_mode','versioning_mode','import_existing_versions','native_settings','native_audit_interval_seconds','partition_background')",&[&bucket]).await?;
	let fields: Value = row.get(0);
	if fields.as_object().is_none_or(|v| v.len() < 5) {
		return Ok(());
	}
	let Some(seed) = tx
		.query_opt(
			"SELECT value FROM config_register WHERE entity_type='buckets' AND entity_id=$1 AND field_path='policy_revision'",
			&[&bucket],
		)
		.await?
	else {
		return Ok(());
	};
	let seed: Value = seed.get(0);
	let mut hash = Sha256::new();
	hash.update(b"s3-hydra-effective-policy-v2\0");
	hash.update(bucket.as_bytes());
	hash.update(serde_json::to_vec(&(seed, fields)).map_err(|_| StateError::Configuration)?);
	let revision = Uuid::from_slice(&hash.finalize()[..16]).map_err(|_| StateError::Configuration)?;
	let old: Uuid = tx
		.query_one("SELECT policy_revision FROM virtual_bucket WHERE id=$1 FOR UPDATE", &[&bucket])
		.await?
		.get(0);
	tx.execute(
		"UPDATE virtual_bucket SET policy_revision=$2,public_revision=CASE WHEN policy_revision<>$2 THEN gen_random_uuid() ELSE public_revision END WHERE id=$1",
		&[&bucket, &revision],
	)
	.await?;
	// The local action has not committed or dispatched IO yet. Never rewrite
	// immutable attempt receipts or any peer envelope while rebinding this job.
	if local_capture {
		tx.execute("UPDATE native_policy_application SET desired_revision=$3,applied_revision=CASE WHEN applied_revision=$2 THEN $3 ELSE applied_revision END WHERE bucket_id=$1 AND desired_revision=$2 AND request_phase NOT IN ('dispatched','unknown')",&[&bucket,&old,&revision]).await?;
	}
	tx.execute(
		"INSERT INTO policy_revision_seen(bucket_id,revision) VALUES($1,$2) ON CONFLICT DO NOTHING",
		&[&bucket, &revision],
	)
	.await?;
	super::control::baseline(tx, "buckets", bucket).await?;
	Ok(())
}
