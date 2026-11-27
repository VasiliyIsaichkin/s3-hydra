use super::{Result, StateError};
use deadpool_postgres::Transaction;
use uuid::Uuid;

/// Complete stable cursor: orders are local to an origin, so equality needs UUID.
pub async fn page<C: tokio_postgres::GenericClient + Sync>(
	db: &C,
	bucket: Uuid,
	after: &[u8],
	inclusive: bool,
	position: Option<(i64, Uuid)>,
	prefix: &[u8],
	upper: Option<Vec<u8>>,
) -> Result<Vec<tokio_postgres::Row>> {
	let (order, revision) = position.map_or((None, None), |(order, id)| (Some(order), Some(id)));
	Ok(db
		.query(
			r#"SELECT r.key_bytes,COALESCE(v.history_order,r.logical_order),v.wire_version_id,r.bytes_count,r.logical_etag,
 floor(extract(epoch FROM r.logical_last_modified))::bigint,r.id=h.head_revision_id,r.kind,r.id
 FROM object_version v JOIN object_revision r ON r.id=v.revision_id
 LEFT JOIN object_head h ON h.bucket_id=r.bucket_id AND h.key_bytes=r.key_bytes
 WHERE r.bucket_id=$1 AND r.kind IN ('put','delete') AND v.removed_at IS NULL
 AND (r.key_bytes>$2 OR (r.key_bytes=$2 AND ($3 OR COALESCE(v.history_order,r.logical_order)<$4 OR (COALESCE(v.history_order,r.logical_order)=$4 AND r.id>$7))))
 AND r.key_bytes>=$5 AND ($6::bytea IS NULL OR r.key_bytes<$6)
 ORDER BY r.key_bytes,COALESCE(v.history_order,r.logical_order) DESC,r.id LIMIT 128"#,
			&[&bucket, &after, &inclusive, &order, &prefix, &upper, &revision],
		)
		.await?)
}

/// Called under the object's finalization lease, in its commit transaction.
pub async fn register(tx: &Transaction<'_>, revision: Uuid) -> Result<Option<String>> {
	let row = tx
		.query_one(
			r#"SELECT bucket_id,key_bytes,logical_version_id,
	 CASE policy_context->>'logicalVersionClass' WHEN 'uuid' THEN 'enabled' WHEN 'null' THEN 'suspended'
	 ELSE COALESCE(policy_context->>'effectiveVersioning',CASE WHEN policy_context->>'versioningMode'='on' THEN 'enabled' ELSE 'never_enabled' END) END
	 ,kind FROM object_revision WHERE id=$1"#,
			&[&revision],
		)
		.await?;
	let bucket: Uuid = row.get(0);
	let key: Vec<u8> = row.get(1);
	let mode: String = row.get(3);
	let wire = match mode.as_str() {
		"enabled" => row.get::<_, Uuid>(2).to_string(),
		"never_enabled" | "suspended" => "null".to_owned(),
		_ => return Err(StateError::Conflict),
	};
	if wire == "null" {
		tx.execute(
			"UPDATE object_version SET selection_hidden=true,removed_at=clock_timestamp() WHERE bucket_id=$1 AND key_bytes=$2 AND wire_version_id='null' AND removed_at IS NULL",
			&[&bucket, &key],
		)
		.await?;
	}
	if mode == "never_enabled" && row.get::<_, String>(4) == "delete" {
		return Ok(None);
	}
	tx.execute(
		"INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id) VALUES($1,$2,$3,$4)",
		&[&revision, &bucket, &key, &wire],
	)
	.await?;
	Ok((mode != "never_enabled").then_some(wire))
}

pub async fn select_null(tx: &tokio_postgres::Transaction<'_>, bucket: Uuid, key: &[u8], selected: Uuid) -> Result<()> {
	let selected_null = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM object_version WHERE revision_id=$1 AND wire_version_id='null' AND logical_removed_at IS NULL)",
			&[&selected],
		)
		.await?
		.get::<_, bool>(0);
	let never = tx
		.query_one(
			"SELECT COALESCE(policy_context->>'effectiveVersioning','never_enabled')='never_enabled' FROM object_revision WHERE id=$1",
			&[&selected],
		)
		.await?
		.get::<_, bool>(0);
	if !selected_null && !never {
		return Ok(());
	}
	tx.execute("UPDATE object_version SET selection_hidden=true,removed_at=COALESCE(removed_at,clock_timestamp()) WHERE bucket_id=$1 AND key_bytes=$2 AND wire_version_id='null' AND revision_id<>$3 AND logical_removed_at IS NULL",&[&bucket,&key,&selected]).await?;
	tx.execute(
		"UPDATE object_version SET selection_hidden=false,removed_at=NULL WHERE revision_id=$1 AND wire_version_id='null' AND logical_removed_at IS NULL",
		&[&selected],
	)
	.await?;
	Ok(())
}
