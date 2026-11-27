use super::{Result, StateError};
use crate::state::types::Lease;
use deadpool_postgres::Transaction;
use uuid::Uuid;

pub async fn commit(tx: &Transaction<'_>, lease: &Lease, source_id: Uuid, attempt_id: Uuid, site: Uuid) -> Result<Uuid> {
	commit_inner(tx, lease, source_id, Some(attempt_id), site).await
}

pub async fn commit_observed(tx: &Transaction<'_>, lease: &Lease, source_id: Uuid, site: Uuid) -> Result<Uuid> {
	commit_inner(tx, lease, source_id, None, site).await
}

async fn commit_inner(tx: &Transaction<'_>, lease: &Lease, source_id: Uuid, attempt_id: Option<Uuid>, site: Uuid) -> Result<Uuid> {
	let operation = tx
		.query_one(
			"SELECT policy_context,expected_parents FROM operation WHERE id=$1 AND state='prepared' FOR UPDATE",
			&[&lease.operation],
		)
		.await?;
	let context: serde_json::Value = operation.get(0);
	let target = Uuid::parse_str(context["targetRevision"].as_str().ok_or(StateError::Conflict)?).map_err(|_| StateError::Conflict)?;
	let parents: Vec<Uuid> = operation.get(1);
	let count = tx
		.execute(
			"UPDATE object_version SET logical_removed_at=clock_timestamp(),removed_at=clock_timestamp(),selection_hidden=false WHERE revision_id=$1 AND removed_at IS NULL",
			&[&target],
		)
		.await?;
	if count != 1 {
		return Err(StateError::Conflict);
	}
	let revision = Uuid::new_v4();
	tx.execute(
		r#"INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,parent_revision_ids,logical_version_id,
	 kind,logical_last_modified,origin_site,origin_source_id,policy_context,logical_order)
	 SELECT $2,o.bucket_id,o.key_bytes,o.key_hash,$3,$4,'delete_version',clock_timestamp(),CASE WHEN $5 THEN o.origin_site END,CASE WHEN NOT $5 THEN $6::uuid END,o.policy_context,
	 COALESCE((SELECT max(r.logical_order) FROM object_revision r WHERE r.bucket_id=o.bucket_id AND r.key_bytes=o.key_bytes),0)+1
	 FROM operation o WHERE o.id=$1"#,
		&[&lease.operation, &revision, &parents, &Uuid::new_v4(),&attempt_id.is_some(),&source_id],
	)
	.await?;
	let selected = tx
		.query_opt(
			r#"SELECT r.id,r.kind FROM object_version v JOIN object_revision r ON r.id=v.revision_id
	 WHERE v.bucket_id=$1 AND v.key_bytes=$2 AND v.removed_at IS NULL ORDER BY COALESCE(v.history_order,r.logical_order) DESC,r.id LIMIT 1"#,
			&[&lease.bucket, &lease.key],
		)
		.await?;
	let head = selected.as_ref().map_or(revision, |r| r.get(0));
	let state = if selected.as_ref().is_some_and(|r| r.get::<_, String>(1) == "put") {
		"live"
	} else {
		"deleted"
	};
	tx.execute(
		"UPDATE object_head SET head_revision_id=$3,selection_revision_id=$4,state=$5,catalog_generation=catalog_generation+1 WHERE bucket_id=$1 AND key_bytes=$2",
		&[&lease.bucket, &lease.key, &head, &revision, &state],
	)
	.await?;
	let mappings = tx
		.query(
			"SELECT source_id,native_version_id,delete_outcome FROM replica_state WHERE revision_id=$1 AND (native_version_id IS NOT NULL OR delete_outcome='absent')",
			&[&target],
		)
		.await?;
	let required: Vec<Uuid> = mappings.iter().map(|r| r.get(0)).collect();
	let logical: Uuid = tx
		.query_one("SELECT logical_version_id FROM object_revision WHERE id=$1", &[&target])
		.await?
		.get(0);
	tx.execute("INSERT INTO delete_record(delete_revision,bucket_id,key_bytes,targeted_logical_version,causal_frontier,required_sources,required_sites) VALUES($1,$2,$3,$4,$5,$6,$7)",
		&[&revision,&lease.bucket,&lease.key,&logical,&parents,&required,&vec![site]]).await?;
	for mapping in mappings {
		let source: Uuid = mapping.get(0);
		let native: Option<String> = mapping.get(1);
		let state = if source == source_id { "verified" } else { "missing" };
		tx.execute(
			r#"INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,state,last_verified,delete_outcome)
		 SELECT id,$2,logical_version_id,$3,$4,CASE WHEN $4='verified' THEN clock_timestamp() END,$5 FROM object_revision WHERE id=$1"#,
			&[&revision, &source, &native, &state, &mapping.get::<_, Option<String>>(2)],
		)
		.await?;
		if source != source_id {
			tx.execute(
				"INSERT INTO repair_job(id,revision_id,destination_source_id,kind) VALUES($1,$2,$3,'delete_version') ON CONFLICT DO NOTHING",
				&[&Uuid::new_v4(), &revision, &source],
			)
			.await?;
		}
		super::aliases::reselect(tx, target, source).await?;
	}
	// A destination may have an older late publication without ever receiving the
	// deleted target. Carry its outstanding selection obligation to the new head.
	super::aliases::head_changed(tx, head, lease.operation).await?;
	// Explicit removal cancels only the deleted version's unfinished copy obligations.
	tx.execute(
		"UPDATE repair_job SET state='complete',blocked_reason='version_deleted',lease_owner=NULL,lease_until=NULL WHERE revision_id=$1 AND kind='repair'",
		&[&target],
	)
	.await?;
	if let Some(attempt_id) = attempt_id {
		tx.execute(
			"UPDATE mutation_attempt SET request_phase='completed',verification_state='verified',updated_at=clock_timestamp() WHERE id=$1",
			&[&attempt_id],
		)
		.await?;
	}
	tx.execute(
		"UPDATE operation SET state='committed',result_revision_id=$2,record_version=record_version+1 WHERE id=$1",
		&[&lease.operation, &revision],
	)
	.await?;
	tx.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp(),phase='committed' WHERE operation_id=$1 AND token=$2",
		&[&lease.operation, &lease.token],
	)
	.await?;
	Ok(revision)
}
