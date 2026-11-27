use super::{
	Result, StateError,
	types::{Lease, Prepare},
};
use crate::state::database::Pool;
use deadpool_postgres::Transaction;

pub async fn prepare(pool: &Pool, request: &Prepare) -> Result<Lease> {
	let mut db = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = db.transaction().await?;
	super::operations::configuration_guard(&tx, request.bucket).await?;
	let mode = tx
		.query_one(
			"SELECT effective_versioning,versioning_mode FROM bucket_policy WHERE bucket_id=$1 FOR SHARE",
			&[&request.bucket],
		)
		.await?;
	if mode.get::<_, String>(0) != "enabled" || mode.get::<_, String>(1) != "on" {
		return Err(StateError::Conflict);
	}
	tx.execute(
		r#"INSERT INTO operation(id,bucket_id,key_bytes,key_hash,origin_site,kind,request_digest,expected_parents,policy_context)
	 VALUES($1,$2,$3,$4,$5,'put',$6,$7,jsonb_build_object('schemaVersion',1,'versioningMode','on',
	 'effectiveVersioning','enabled','versionedStaging',true,
	 'bucketRevision',(SELECT desired_revision FROM virtual_bucket WHERE id=$2)))"#,
		&[
			&request.id,
			&request.bucket,
			&request.key.bytes(),
			&request.key.hash(),
			&request.site,
			&&request.request_digest[..],
			&request.expected_parents,
		],
	)
	.await?;
	tx.execute(
		"INSERT INTO object_body_lease(operation_id,owner_instance,token,state,expires_at) VALUES($1,$2,1,'uploading',clock_timestamp()+interval '60 seconds')",
		&[&request.id, &request.owner],
	)
	.await?;
	tx.commit().await.map_err(|_| StateError::CommitUnknown)?;
	Ok(Lease {
		operation: request.id,
		bucket: request.bucket,
		key: request.key.bytes().to_vec(),
		owner: request.owner,
		token: 1,
		dispatch_token: 1,
	})
}

pub(crate) async fn lock(tx: &Transaction<'_>, lease: &Lease) -> Result<bool> {
	Ok(tx.query_opt("SELECT operation_id FROM object_body_lease WHERE operation_id=$1 AND owner_instance=$2 AND token=$3 AND state='uploading' AND expires_at>clock_timestamp() FOR UPDATE",
		&[&lease.operation,&lease.owner,&lease.token]).await?.is_some())
}

/// An expired body was never allowed to publish. Preserve each native cleanup
/// obligation separately; even an unknown Create receipt is not discarded here.
pub async fn reap(pool: &Pool) -> Result<()> {
	let mut db = pool.get().await.map_err(|_| StateError::Unavailable)?;
	let tx = db.transaction().await?;
	let rows = tx
		.query(
			r#"SELECT b.operation_id FROM object_body_lease b JOIN operation o ON o.id=b.operation_id
		WHERE b.state='uploading' AND b.expires_at<=clock_timestamp() AND o.state='prepared'
		AND NOT EXISTS(SELECT 1 FROM object_finalization f WHERE f.operation_id=o.id)
		AND NOT EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=o.id
		AND (m.completion_authorized OR m.request_phase IN ('publish_dispatched','native_completed','completed')))
		ORDER BY b.expires_at,b.operation_id FOR UPDATE OF b,o SKIP LOCKED LIMIT 8"#,
			&[],
		)
		.await?;

	for row in rows {
		let operation: uuid::Uuid = row.get(0);
		tx.execute("UPDATE object_body_lease SET state='failed' WHERE operation_id=$1", &[&operation])
			.await?;
		tx.execute(
			"UPDATE operation SET state='failed',record_version=record_version+1,updated_at=clock_timestamp() WHERE id=$1",
			&[&operation],
		)
		.await?;
	}

	super::commit(tx).await
}
