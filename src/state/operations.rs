use super::{Result, StateError, outbox, types::*};
use crate::state::database::Pool;
use uuid::Uuid;

pub async fn parents<C: tokio_postgres::GenericClient + Sync>(db: &C, bucket: Uuid, key: &[u8]) -> Result<Vec<Uuid>> {
	let mut parents=db.query_opt("SELECT CASE WHEN cardinality(causal_frontier)>0 THEN causal_frontier ELSE array_remove(ARRAY[head_revision_id],NULL) END FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",&[&bucket,&key]).await?.map_or_else(Vec::new,|r|r.get::<_,Vec<Uuid>>(0));
	parents.sort();
	parents.dedup();
	if parents.len() > 64 {
		return Err(StateError::Conflict);
	}
	Ok(parents)
}

pub async fn prepare(pool: &Pool, request: &Prepare, lease_ms: i64) -> Result<Lease> {
	if !(1..=60_000).contains(&lease_ms) {
		return Err(StateError::Configuration);
	}
	let mut client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = client.transaction().await?;
	configuration_guard(&tx, request.bucket).await?;
	let known_conflict=tx.query_one("SELECT EXISTS(SELECT 1 FROM peer_inflight i JOIN bucket_policy p ON p.bucket_id=i.bucket_id WHERE i.bucket_id=$1 AND i.key_bytes=$2 AND i.expires_at>clock_timestamp() AND p.effective_versioning<>'enabled')",&[&request.bucket,&request.key.bytes()]).await?.get::<_,bool>(0);
	if known_conflict {
		return Err(StateError::Conflict);
	}
	let added = tx
		.execute(
			r#"INSERT INTO operation(id,bucket_id,key_bytes,key_hash,origin_site,kind,request_digest,expected_parents,policy_context)
	    VALUES($1,$2,$3,$4,$5,$6,$7,$8,
	      jsonb_build_object('schemaVersion',1,'versioningMode',
	        COALESCE((SELECT versioning_mode FROM bucket_policy WHERE bucket_id=$2),'off'),
	        'effectiveVersioning',COALESCE((SELECT effective_versioning FROM bucket_policy WHERE bucket_id=$2),'never_enabled')))
	    ON CONFLICT(id) DO NOTHING"#,
			&[
				&request.id,
				&request.bucket,
				&request.key.bytes(),
				&request.key.hash(),
				&request.site,
				&request.kind.sql(),
				&&request.request_digest[..],
				&request.expected_parents,
			],
		)
		.await?;
	if added == 0 {
		return Err(StateError::Conflict);
	}
	let row = tx.query_opt("INSERT INTO object_lease(bucket_id,key_bytes,key_hash,owner_instance,token,expires_at,operation_id) VALUES($1,$2,$3,$4,1,clock_timestamp()+($5::bigint * interval '1 millisecond'),$6) ON CONFLICT(bucket_id,key_bytes) DO UPDATE SET owner_instance=excluded.owner_instance,token=object_lease.token+1,expires_at=excluded.expires_at,operation_id=excluded.operation_id,phase='prepared' WHERE object_lease.expires_at<=clock_timestamp() RETURNING token::bigint",
        &[&request.bucket,&request.key.bytes(),&request.key.hash(),&request.owner,&lease_ms,&request.id]).await?.ok_or(StateError::StaleLease)?;
	// Lock is acquired before checking the head; no SKIP LOCKED for catalog reads.
	// This separate statement sees any phase committed while we waited for the
	// lease row. Reject inside the transaction so a retry cannot orphan recovery.
	let unresolved:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND o.id<>$3 AND (m.request_phase IN ('publish_armed','publish_dispatched','native_completed') OR (m.completion_authorized AND m.request_phase IN ('create_dispatched','staging'))))", &[&request.bucket,&request.key.bytes(),&request.id]).await?.get(0);
	if unresolved {
		return Err(StateError::Conflict);
	}
	let parents = parents(&*tx, request.bucket, request.key.bytes()).await?;
	if parents != request.expected_parents {
		return Err(StateError::Conflict);
	}
	let lease = Lease {
		operation: request.id,
		bucket: request.bucket,
		key: request.key.bytes().to_vec(),
		owner: request.owner,
		token: row.get(0),
		dispatch_token: row.get(0),
	};
	tx.commit().await.map_err(|_| StateError::CommitUnknown)?;
	Ok(lease)
}

/// Serialize a prepared mutation with management's versioning transition.
/// The shared bucket lock ends at prepare commit, before any S3 request.
pub(crate) async fn configuration_guard(tx: &tokio_postgres::Transaction<'_>, bucket: Uuid) -> Result<()> {
	let row=tx.query_opt("SELECT v.id,EXISTS(SELECT 1 FROM bucket_policy p WHERE p.bucket_id=v.id AND (p.versioning_mode='on') IS DISTINCT FROM (p.effective_versioning='enabled')) FROM virtual_bucket v WHERE v.id=$1 AND NOT v.deleted FOR SHARE", &[&bucket]).await?.ok_or(StateError::Conflict)?;
	if tx
		.query_one("SELECT EXISTS(SELECT 1 FROM bucket_barrier_slot WHERE bucket_id=$1)", &[&bucket])
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Conflict);
	}
	if row.get::<_, bool>(1) {
		return Err(StateError::Conflict);
	}
	Ok(())
}
pub async fn renew(pool: &Pool, lease: &Lease, lease_ms: i64) -> Result<()> {
	if !(1..=60_000).contains(&lease_ms) {
		return Err(StateError::Configuration);
	}
	let client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	if client.execute("UPDATE object_body_lease SET expires_at=clock_timestamp()+($4::bigint*interval '1 millisecond') WHERE operation_id=$1 AND owner_instance=$2 AND token=$3 AND state='uploading' AND expires_at>clock_timestamp()",
		&[&lease.operation,&lease.owner,&lease.token,&lease_ms]).await?==1 {return Ok(());}
	let changed = client.execute("UPDATE object_lease SET expires_at=clock_timestamp()+($6::bigint*interval '1 millisecond') WHERE bucket_id=$1 AND key_bytes=$2 AND owner_instance=$3 AND token=$4 AND operation_id=$5 AND expires_at>clock_timestamp()",
        &[&lease.bucket,&lease.key,&lease.owner,&lease.token,&lease.operation,&lease_ms]).await?;
	if changed == 0 {
		return Err(StateError::StaleLease);
	}
	Ok(())
}
pub async fn lookup(pool: &Pool, id: Uuid, digest: &[u8; 32]) -> Result<Option<DurableOutcome>> {
	let client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let Some(row) = client
		.query_opt("SELECT request_digest::bytea,state,result_revision_id FROM operation WHERE id=$1", &[&id])
		.await?
	else {
		return Ok(None);
	};
	if row.get::<_, Vec<u8>>(0) != digest[..] {
		return Err(StateError::Conflict);
	}
	Ok(Some(match row.get::<_, &str>(1) {
		"prepared" => DurableOutcome::Prepared,
		"indeterminate" => DurableOutcome::Indeterminate,
		"metadata_committed" | "committed" | "replicating" | "converged" => {
			DurableOutcome::MetadataCommitted(row.get::<_, Option<Uuid>>(2).ok_or(StateError::Conflict)?)
		}
		"failed" => DurableOutcome::Failed,
		_ => return Err(StateError::Conflict),
	}))
}
pub async fn mark_indeterminate(pool: &Pool, lease: &Lease) -> Result<()> {
	let mut client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = client.transaction().await?;
	lock_lease(&tx, lease).await?;
	tx.execute(
		"UPDATE operation SET state='indeterminate',record_version=record_version+1,updated_at=clock_timestamp() WHERE id=$1 AND state='prepared'",
		&[&lease.operation],
	)
	.await?;
	tx.commit().await.map_err(|_| StateError::CommitUnknown)
}
pub(crate) async fn lock_lease(tx: &deadpool_postgres::Transaction<'_>, lease: &Lease) -> Result<()> {
	let row=tx.query_opt("SELECT token::bigint FROM object_lease WHERE bucket_id=$1 AND key_bytes=$2 AND owner_instance=$3 AND token=$4 AND operation_id=$5 AND expires_at>clock_timestamp() FOR UPDATE", &[&lease.bucket,&lease.key,&lease.owner,&lease.token,&lease.operation]).await?;
	if row.is_none() {
		return Err(StateError::StaleLease);
	}
	Ok(())
}
/// Atomic catalog/outbox decision. Caller must separately prove native completion before any S3 ACK.
pub async fn commit_metadata(pool: &Pool, lease: &Lease, decision: &MetadataDecision) -> Result<()> {
	if decision.bytes_count.is_some_and(|v| v < 0) {
		return Err(StateError::Configuration);
	}
	let mut client = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = client.transaction().await?;
	lock_lease(&tx, lease).await?;
	let row = tx
		.query_one(
			"SELECT state,kind,origin_site,expected_parents FROM operation WHERE id=$1 FOR UPDATE",
			&[&lease.operation],
		)
		.await?;
	if row.get::<_, &str>(0) != "prepared" {
		return Err(StateError::Conflict);
	}
	let kind: String = row.get(1);
	let site: Uuid = row.get(2);
	let parents: Vec<Uuid> = row.get(3);
	tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,parent_revision_ids,logical_version_id,kind,bytes_count,sha256,origin_site) SELECT $1,bucket_id,key_bytes,key_hash,$2,$3,kind,$4,$5,origin_site FROM operation WHERE id=$6",
        &[&decision.revision,&parents,&decision.logical_version,&decision.bytes_count,&decision.sha256.map(|v|v.to_vec()),&lease.operation]).await?;
	let state = if kind == "delete" { "deleted" } else { "payload_lost" };
	// No verified S3 replica exists in this foundation primitive: never mark it live.
	tx.execute("INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state,catalog_generation) SELECT bucket_id,key_bytes,key_hash,$2,$3,1 FROM operation WHERE id=$1 ON CONFLICT(bucket_id,key_bytes) DO UPDATE SET head_revision_id=excluded.head_revision_id,state=excluded.state,catalog_generation=object_head.catalog_generation+1", &[&lease.operation,&decision.revision,&state]).await?;
	if kind == "delete" {
		tx.execute(
			"INSERT INTO delete_record(delete_revision,bucket_id,key_bytes,causal_frontier,required_sources,required_sites) VALUES($1,$2,$3,$4,'{}',$5)",
			&[&decision.revision, &lease.bucket, &lease.key, &parents, &vec![site]],
		)
		.await?;
	}
	let payload =
		serde_json::to_vec(&serde_json::json!({"schemaVersion":1,"operationId":lease.operation,"revisionId":decision.revision,"state":"metadata_committed"}))
			.map_err(|_| StateError::Configuration)?;
	outbox::insert(
		&tx,
		&Event {
			id: decision.event_id,
			producer: lease.operation,
			kind: "MetadataDecision",
			payload: &payload,
		},
	)
	.await?;
	for source in &decision.repair_sources {
		tx.execute(
			"INSERT INTO repair_job(id,revision_id,destination_source_id,kind) VALUES($1,$2,$3,'repair') ON CONFLICT(revision_id,destination_source_id,kind) DO NOTHING",
			&[&Uuid::new_v4(), &decision.revision, source],
		)
		.await?;
	}
	tx.execute(
		"UPDATE operation SET state='metadata_committed',result_revision_id=$2,record_version=record_version+1,updated_at=clock_timestamp() WHERE id=$1",
		&[&lease.operation, &decision.revision],
	)
	.await?;
	let changed=tx.execute("UPDATE object_lease SET expires_at=clock_timestamp(),phase='metadata_committed' WHERE bucket_id=$1 AND key_bytes=$2 AND token=$3 AND expires_at>clock_timestamp()", &[&lease.bucket,&lease.key,&lease.token]).await?;
	if changed == 0 {
		return Err(StateError::StaleLease);
	}
	super::commit(tx).await
}
