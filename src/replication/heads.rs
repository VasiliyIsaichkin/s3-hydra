use super::{
	Clock,
	journal::Context,
	object_order::{self, Candidate},
};
use crate::state::{Result, StateError};
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub async fn execution(tx: &Transaction<'_>, context: Context, revision: Uuid) -> Result<Uuid> {
	if let Some(row) = tx
		.query_opt("SELECT operation_id FROM revision_execution WHERE revision_id=$1", &[&revision])
		.await?
	{
		return Ok(row.get(0));
	}
	let existing = tx
		.query_opt("SELECT id FROM operation WHERE result_revision_id=$1 ORDER BY id LIMIT 1", &[&revision])
		.await?;
	let operation = if let Some(row) = existing {
		row.get(0)
	} else {
		let id = Uuid::new_v4();
		tx.execute("INSERT INTO operation(id,bucket_id,key_bytes,key_hash,origin_site,kind,request_digest,result_revision_id,state,expected_parents,policy_context) SELECT $2,bucket_id,key_bytes,key_hash,COALESCE(origin_site,$3),kind,$4,id,'committed',parent_revision_ids,policy_context FROM object_revision WHERE id=$1",&[&revision,&id,&context.site,&Sha256::digest(revision.as_bytes()).to_vec()]).await?;
		id
	};
	tx.execute(
		"INSERT INTO revision_execution(revision_id,operation_id,execution_site) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
		&[&revision, &operation, &context.site],
	)
	.await?;
	Ok(operation)
}

/// Logical selection only. Physical work uses the normal durable per-source queues.
pub async fn merge(tx: &Transaction<'_>, context: Context, bucket: Uuid, key: &[u8], incoming: &[Uuid]) -> Result<Uuid> {
	if incoming.is_empty() || incoming.len() > 64 {
		return Err(StateError::Peer("HEAD_INPUT_BOUNDS"));
	}
	let row=tx.query_one("INSERT INTO object_head(bucket_id,key_bytes,key_hash,state) VALUES($1,$2,$3,'conflict') ON CONFLICT(bucket_id,key_bytes) DO UPDATE SET key_hash=object_head.key_hash RETURNING head_revision_id,causal_frontier,selection_revision_id,(extract(epoch FROM selection_modified_at)*1000000)::bigint",&[&bucket,&key,&Sha256::digest(key).to_vec()]).await?;
	let previous: Option<Uuid> = row.get(0);
	let previous_frontier: Vec<Uuid> = row.get(1);
	let mut roots = previous_frontier.clone();
	roots.extend(previous);
	roots.extend_from_slice(incoming);
	roots.sort();
	roots.dedup();
	if roots.len() > 128 {
		return Err(StateError::Peer("HEAD_INPUT_BOUNDS"));
	}
	let rows=tx.query("WITH RECURSIVE graph AS (SELECT r.id,r.parent_revision_ids FROM object_revision r WHERE r.id=ANY($1) AND r.bucket_id=$2 AND r.key_bytes=$3 UNION SELECT r.id,r.parent_revision_ids FROM graph g JOIN object_revision r ON r.id=ANY(g.parent_revision_ids) WHERE r.bucket_id=$2 AND r.key_bytes=$3) SELECT r.id,r.parent_revision_ids,r.origin_site,COALESCE((r.clock).utc_ms,(f.clock).utc_ms,floor(extract(epoch FROM r.logical_last_modified)*1000)::bigint,0),COALESCE((r.clock).logical_counter,(f.clock).logical_counter,0)::bigint,COALESCE((r.clock).site_id,(f.clock).site_id,r.origin_site,$4),COALESCE((r.clock).action_id,(f.clock).action_id,r.id),COALESCE((extract(epoch FROM r.logical_last_modified)*1000000)::bigint,0),r.kind IN ('put','delete') AND NOT EXISTS(SELECT 1 FROM object_version v WHERE v.revision_id=r.id AND v.logical_removed_at IS NOT NULL),r.kind='delete_version' FROM graph g JOIN object_revision r ON r.id=g.id LEFT JOIN local_projection_fact f ON f.kind='object_commit' AND f.identity=r.id::text LIMIT 8193",&[&roots,&bucket,&key,&context.site]).await?;
	if rows.len() > 8192 || roots.iter().any(|id| !rows.iter().any(|r| r.get::<_, Uuid>(0) == *id)) {
		return Err(StateError::Peer("PENDING_REVISION_GRAPH"));
	}
	let candidates = rows
		.iter()
		.map(|r| Candidate {
			id: r.get(0),
			parents: r.get(1),
			origin: r.get(2),
			clock: Clock {
				utc_ms: r.get(3),
				logical_counter: r.get::<_, i64>(4) as u64,
				site_id: r.get::<_, Uuid>(5).as_bytes().to_vec(),
				action_id: r.get::<_, Uuid>(6).as_bytes().to_vec(),
			},
			external_time_us: r.get(7),
			selectable: r.get(8),
			removal: r.get(9),
		})
		.collect::<Vec<_>>();
	let policy = tx.query_one("SELECT conflict_mode FROM bucket_policy WHERE bucket_id=$1", &[&bucket]).await?;
	let primary = super::primary::current(tx, context.primary).await?;
	let (mut selected, frontier) = object_order::choose(&candidates, policy.get::<_, String>(0).as_str(), primary)?;
	let settled = super::resolution::settled(tx, bucket, key, &frontier).await?;
	if let Some((_, fixed)) = settled {
		selected = fixed;
	}
	let selection = if let Some((id, _)) = settled {
		Some(id)
	} else if frontier.len() > 1 || frontier.first() != Some(&selected) {
		Some(super::resolution::select(tx, context, bucket, key, &frontier, selected).await?)
	} else {
		None
	};
	let kind: String = tx.query_one("SELECT kind FROM object_revision WHERE id=$1", &[&selected]).await?.get(0);
	let changed = previous != Some(selected) || previous_frontier != frontier;
	let mut modified = candidates
		.iter()
		.filter(|r| frontier.contains(&r.id))
		.map(|r| r.clock.utc_ms.saturating_mul(1000).max(r.external_time_us))
		.max()
		.unwrap_or(0);
	if let Some(id) = selection {
		modified = modified.max(
			tx.query_one("SELECT selection_modified_us FROM head_resolution WHERE resolution_id=$1", &[&id])
				.await?
				.get::<_, i64>(0),
		);
	}
	tx.execute("UPDATE object_head SET head_revision_id=$3,causal_frontier=$4,state=$5,selection_revision_id=$8,catalog_generation=catalog_generation+CASE WHEN head_revision_id IS DISTINCT FROM $3 THEN 1 ELSE 0 END,selection_modified_at=CASE WHEN $6 OR $8::uuid IS NULL THEN to_timestamp(($7::bigint/1000000)::double precision)+($7::bigint%1000000)*interval '1 microsecond' ELSE selection_modified_at END WHERE bucket_id=$1 AND key_bytes=$2",&[&bucket,&key,&selected,&frontier,&if matches!(kind.as_str(),"delete"|"delete_version"){"deleted"}else{"live"},&changed,&modified,&selection]).await?;
	execution(tx, context, selected).await?;
	crate::state::versions::select_null(tx, bucket, key, selected).await?;
	super::materialize::availability(tx, bucket, key).await?;
	let incorporated = candidates.iter().map(|r| r.id).collect::<Vec<_>>();
	tx.execute(
		"DELETE FROM peer_inflight i USING revision_origin_operation r WHERE r.revision_id=ANY($1) AND r.producer_site=i.producer_site AND r.operation_id=i.operation_id",
		&[&incorporated],
	)
	.await?;
	tx.execute(
		"UPDATE head_resolution SET superseded=true WHERE bucket_id=$1 AND key_bytes=$2 AND covered_heads<>$3 AND NOT settled",
		&[&bucket, &key, &frontier],
	)
	.await?;
	super::materialize::queue(tx, context, bucket, key, selected, incoming, changed && frontier.len() > 1).await?;
	Ok(selected)
}
