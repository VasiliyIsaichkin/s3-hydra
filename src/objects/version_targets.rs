use super::{ObjectService, model::unavailable};
use s3s::S3Result;
use uuid::Uuid;

/// Snapshot all known physical materializations before destructive dispatch.
/// A partial receipt retires only the exact IDs whose calls actually completed.
pub async fn prepare(service: &ObjectService, attempt: Uuid, target: Uuid, source: Uuid) -> S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	// A later acknowledged null write replaces this physical slot. The old
	// obligation is satisfied by replacement, never by deleting the new slot.
	let replacement = tx
		.query_opt(
			r#"SELECT newer.id FROM object_revision old JOIN object_revision newer
		ON newer.bucket_id=old.bucket_id AND newer.key_bytes=old.key_bytes AND newer.id<>old.id
		JOIN object_version v ON v.revision_id=newer.id AND v.removed_at IS NULL
		JOIN replica_state s ON s.revision_id=newer.id AND s.source_id=$2
		WHERE old.id=$1 AND s.native_version_id='null' AND s.state='verified' LIMIT 1"#,
			&[&target, &source],
		)
		.await
		.map_err(unavailable)?
		.map(|r| r.get::<_, Uuid>(0));
	let rows = tx.query(
		"SELECT native_version_id FROM native_version_alias WHERE revision_id=$1 AND source_id=$2 AND state<>'deleted' UNION SELECT native_version_id FROM replica_state WHERE revision_id=$1 AND source_id=$2 AND native_version_id IS NOT NULL LIMIT 1001",
		&[&target, &source],
	).await.map_err(unavailable)?;
	let absent: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM replica_state WHERE revision_id=$1 AND source_id=$2 AND state IN ('verified','stale') AND delete_outcome='absent')",
			&[&target, &source],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	if rows.is_empty() && !absent && replacement.is_none() || rows.len() > 1000 {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let versions: Vec<String> = rows
		.iter()
		.map(|r| r.get(0))
		.filter(|v: &String| v != "null" || replacement.is_none())
		.collect();
	let expected = serde_json::json!({"noNativeTarget":versions.is_empty() && (absent || replacement.is_some()),"deleteVersions":versions,"targetRevision":target,"retiredMutableSlot":replacement});
	tx.execute(
		"UPDATE mutation_attempt SET expected_native_state=$2 WHERE id=$1 AND source_id=$3 AND request_phase='prepared'",
		&[&attempt, &expected, &source],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}

pub async fn confirmed(service: &ObjectService, attempt: Uuid, dispatch: i64, version: &str) -> S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let row = tx.query_opt(
		"UPDATE mutation_attempt SET native_result=COALESCE(native_result,'{}')||jsonb_build_object('deletedVersions',COALESCE(native_result->'deletedVersions','[]')||to_jsonb($3::text)),updated_at=clock_timestamp() WHERE id=$1 AND dispatch_token=$2 AND request_phase='publish_dispatched' RETURNING expected_native_state->>'targetRevision',source_id",
		&[&attempt,&dispatch,&version],
	).await.map_err(unavailable)?.ok_or_else(||s3s::s3_error!(OperationAborted))?;
	let target = row.get::<_, String>(0).parse::<Uuid>().map_err(unavailable)?;
	let source: Uuid = row.get(1);
	tx.execute(
		"UPDATE native_version_alias SET state='deleted' WHERE revision_id=$1 AND source_id=$2 AND native_version_id=$3",
		&[&target, &source, &version],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}
