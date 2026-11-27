use super::preview;
use crate::{
	recovery::{operations::Lease, worker::Worker},
	state::{Result, StateError},
};
use uuid::Uuid;
pub(super) async fn step(worker: &Worker, lease: &Lease) -> Result<bool> {
	let mut c = worker.management.recovery_pool.get().await?;
	let tx = c.transaction().await?;
	preview::lock(&tx, lease).await?;
	preview::check_inputs(&tx, lease.id).await?;
	let row = tx
		.query_opt(
			"SELECT bucket_id,policy,source_order,choice_cursor FROM hydra.s3_recovery_bucket WHERE preview_id=$1 AND NOT choices_complete ORDER BY bucket_id LIMIT 1",
			&[&lease.id],
		)
		.await?;
	let Some(row) = row else {
		let unresolved: bool = tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM hydra.s3_recovery_choice WHERE preview_id=$1 AND candidate_id IS NULL)",
				&[&lease.id],
			)
			.await?
			.get(0);
		let mixed: bool = tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM hydra.s3_recovery_source WHERE preview_id=$1 GROUP BY bucket_id HAVING count(DISTINCT native_mode)<>1)",
				&[&lease.id],
			)
			.await?
			.get(0);
		if mixed {
			return Err(StateError::Peer("S3_RECOVERY_VERSIONING_MISMATCH"));
		}
		tx.execute(
			"UPDATE hydra.s3_recovery_preview SET state=$2,revision=gen_random_uuid() WHERE id=$1",
			&[&lease.id, &if unresolved { "conflicts" } else { "ready" }],
		)
		.await?;
		crate::state::commit(tx).await?;
		return Ok(true);
	};
	let bucket: Uuid = row.get(0);
	let policy: String = row.get(1);
	let order: Vec<Uuid> = row.get(2);
	let after: Option<Vec<u8>> = row.get(3);
	let keys=tx.query("SELECT DISTINCT key_bytes FROM hydra.s3_recovery_candidate WHERE preview_id=$1 AND bucket_id=$2 AND ($3::bytea IS NULL OR key_bytes>$3) ORDER BY key_bytes LIMIT 32", &[&lease.id,&bucket,&after]).await?;
	for key in &keys {
		let key: Vec<u8> = key.get(0);
		let rows=tx.query("SELECT c.id,c.source_id,c.delete_marker,c.payload_sha256,c.properties,c.native_mtime_us,s.native_mode,c.native_version FROM hydra.s3_recovery_candidate c JOIN hydra.s3_recovery_source s ON s.preview_id=c.preview_id AND s.source_id=c.source_id WHERE c.preview_id=$1 AND c.bucket_id=$2 AND c.key_bytes=$3 AND c.native_latest AND c.state='verified' ORDER BY array_position($4::uuid[],c.source_id),c.id LIMIT 33", &[&lease.id,&bucket,&key,&order]).await?;
		if rows.is_empty() || rows.len() > 32 {
			return Err(StateError::Peer("S3_RECOVERY_CURRENT_IDENTITY"));
		}
		let mut seen = std::collections::HashSet::new();
		if rows.iter().any(|r| !seen.insert(r.get::<_, Uuid>(1))) {
			return Err(StateError::Peer("S3_RECOVERY_CURRENT_IDENTITY"));
		}
		let equal = |a: &tokio_postgres::Row, b: &tokio_postgres::Row| {
			a.get::<_, bool>(2) == b.get::<_, bool>(2)
				&& a.get::<_, Option<Vec<u8>>>(3) == b.get::<_, Option<Vec<u8>>>(3)
				&& a.get::<_, Option<serde_json::Value>>(4) == b.get::<_, Option<serde_json::Value>>(4)
		};
		let identical = rows.iter().all(|r| equal(&rows[0], r));
		let chosen = if policy == "manual" && !identical || policy == "native_last_modified" && rows.iter().any(|r| r.get::<_, Option<i64>>(5).is_none()) {
			None
		} else if policy == "native_last_modified" {
			rows.iter()
				.enumerate()
				.max_by_key(|(index, r)| (r.get::<_, Option<i64>>(5), std::cmp::Reverse(*index)))
				.map(|(_, r)| r)
		} else {
			rows.first()
		};
		let loss = chosen.is_some_and(|winner| {
			rows.iter().any(|r| {
				!equal(winner, r) && !r.get::<_, bool>(2) && r.get::<_, String>(6) != "enabled" && matches!(r.get::<_, String>(7).as_str(), "" | "null")
			})
		});
		let chosen = chosen.map(|r| r.get::<_, Uuid>(0));
		tx.execute(
			"INSERT INTO hydra.s3_recovery_choice(preview_id,bucket_id,key_bytes,candidate_id,loss_required) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
			&[&lease.id, &bucket, &key, &chosen, &loss],
		)
		.await?;
	}
	tx.execute(
		"UPDATE hydra.s3_recovery_bucket SET choice_cursor=$3,choices_complete=$4 WHERE preview_id=$1 AND bucket_id=$2",
		&[&lease.id, &bucket, &keys.last().map(|r| r.get::<_, Vec<u8>>(0)).or(after), &keys.is_empty()],
	)
	.await?;
	crate::state::commit(tx).await?;
	Ok(true)
}
