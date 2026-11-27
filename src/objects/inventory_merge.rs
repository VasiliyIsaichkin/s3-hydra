use super::{ObjectService, model::unavailable, registry::Source, state};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

pub async fn queue(tx: &deadpool_postgres::Transaction<'_>, bucket: Uuid, revision: Uuid, verified: Uuid) -> s3s::S3Result<()> {
	tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,state) SELECT r.id,b.source_id,r.logical_version_id,'missing' FROM object_revision r JOIN bucket_source b ON b.bucket_id=r.bucket_id WHERE r.id=$1 AND b.bucket_id=$2 AND b.source_id<>$3 AND b.desired_enabled AND b.applied_state IN ('active','initializing') ON CONFLICT DO NOTHING", &[&revision,&bucket,&verified]).await.map_err(unavailable)?;
	tx.execute("INSERT INTO repair_job(id,revision_id,destination_source_id,kind) SELECT gen_random_uuid(),r.revision_id,r.source_id,'repair' FROM replica_state r WHERE r.revision_id=$1 AND r.state<>'verified' ON CONFLICT DO NOTHING", &[&revision]).await.map_err(unavailable)?;
	Ok(())
}

pub async fn existing(service: &Arc<ObjectService>, source: &Source, bucket: Uuid, key: &str) -> s3s::S3Result<()> {
	let row=service.pools.background.get().await.map_err(unavailable)?.query_one("SELECT h.state,r.origin_source_id,EXISTS(SELECT 1 FROM replica_state s WHERE s.revision_id=r.id AND s.source_id=$3 AND s.state='verified') FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2", &[&bucket,&key.as_bytes(),&source.id]).await.map_err(unavailable)?;
	if row.get::<_, String>(0) != "live" || row.get::<_, Option<Uuid>>(1).is_none() || row.get::<_, bool>(2) {
		return Ok(());
	}
	let lease = state::prepare(service, bucket, key, Sha256::digest(format!("inventory_merge:{}:{key}", source.id)).into()).await?;
	let _renewal = state::renew(service.clone(), lease.clone());
	let result = merge(service, source, &lease, key).await;
	if result.is_err() {
		let _ = state::failed(service, &lease).await;
	}
	result
}

async fn merge(service: &ObjectService, source: &Source, lease: &crate::state::types::Lease, key: &str) -> s3s::S3Result<()> {
	let (facts, etag, version, modified) = super::inventory::read(source, key, service).await?;
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	crate::state::operations::lock_lease(&tx, lease).await.map_err(unavailable)?;
	if tx.query_opt("SELECT s.id FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id WHERE s.id=$1 AND s.config_generation=$2 AND c.generation=$3 AND NOT s.deleted AND NOT c.deleted FOR SHARE OF s,c", &[&source.id,&source.config,&source.credential]).await.map_err(unavailable)?.is_none(){return Err(s3s::s3_error!(OperationAborted));}
	let row=tx.query_one("SELECT h.state,r.id,r.origin_source_id,r.bytes_count,r.sha256,r.metadata,extract(epoch FROM r.logical_last_modified)::double precision FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2", &[&lease.bucket,&lease.key]).await.map_err(unavailable)?;
	let old: Uuid = row.get(1);
	let mut revision = old;
	let mut event = "InventoryReplicaVerified";
	if row.get::<_, String>(0) == "live" && row.get::<_, Option<Uuid>>(2).is_some() {
		let metadata = serde_json::to_value(&facts.properties).map_err(unavailable)?;
		let identical = row.get::<_, i64>(3) == facts.size && row.get::<_, Vec<u8>>(4) == facts.sha256 && row.get::<_, serde_json::Value>(5) == metadata;
		if identical {
			crate::state::aliases::record(&tx, old, source.id, version.as_deref(), Some(&etag))
				.await
				.map_err(unavailable)?;
			tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,verified_size,verified_hash,state,last_verified) SELECT id,$2,logical_version_id,$3,$4,bytes_count,sha256,'verified',clock_timestamp() FROM object_revision WHERE id=$1 ON CONFLICT(revision_id,source_id) DO UPDATE SET native_version_id=excluded.native_version_id,native_etag=excluded.native_etag,verified_size=excluded.verified_size,verified_hash=excluded.verified_hash,state='verified',last_verified=excluded.last_verified", &[&old,&source.id,&version,&etag]).await.map_err(unavailable)?;
			tx.execute(
				"UPDATE repair_job SET state='complete',lease_owner=NULL,lease_until=NULL WHERE revision_id=$1 AND destination_source_id=$2 AND kind='repair'",
				&[&old, &source.id],
			)
			.await
			.map_err(unavailable)?;
		} else if modified > row.get::<_, f64>(6) {
			// Initial objects have no known site author. The documented time order
			// applies; provider LastModified is not presented as a site clock.
			revision = Uuid::new_v4();
			event = "InventoryWinnerSelected";
			tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,parent_revision_ids,logical_version_id,kind,bytes_count,sha256,logical_etag,logical_last_modified,metadata,origin_source_id,policy_context,logical_order) SELECT $2,bucket_id,key_bytes,key_hash,$3,$4,'put',$5,$6,$7,to_timestamp($8::double precision),$9,$10,policy_context,COALESCE((SELECT max(r.logical_order) FROM object_revision r WHERE r.bucket_id=o.bucket_id AND r.key_bytes=o.key_bytes),0)+1 FROM operation o WHERE id=$1", &[&lease.operation,&revision,&vec![old],&Uuid::new_v4(),&facts.size,&facts.sha256,&facts.etag,&modified,&metadata,&source.id]).await.map_err(unavailable)?;
			crate::state::versions::register(&tx, revision).await.map_err(unavailable)?;
			crate::state::aliases::record(&tx, revision, source.id, version.as_deref(), Some(&etag))
				.await
				.map_err(unavailable)?;
			tx.execute(
				"UPDATE replica_state SET state='stale' WHERE revision_id=$1 AND (native_version_id IS NULL OR native_version_id='null') AND delete_outcome IS DISTINCT FROM 'absent'",
				&[&old],
			)
			.await
			.map_err(unavailable)?;
			tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,verified_size,verified_hash,state,last_verified) SELECT id,$2,logical_version_id,$3,$4,bytes_count,sha256,'verified',clock_timestamp() FROM object_revision WHERE id=$1", &[&revision,&source.id,&version,&etag]).await.map_err(unavailable)?;
			tx.execute(
				"UPDATE object_head SET head_revision_id=$3,catalog_generation=catalog_generation+1 WHERE bucket_id=$1 AND key_bytes=$2 AND head_revision_id=$4",
				&[&lease.bucket, &lease.key, &revision, &old],
			)
			.await
			.map_err(unavailable)?;
			tx.execute(
				"UPDATE operation SET state='committed',result_revision_id=$2 WHERE id=$1",
				&[&lease.operation, &revision],
			)
			.await
			.map_err(unavailable)?;
			queue(&tx, lease.bucket, revision, source.id).await?;
		} else if modified == row.get::<_, f64>(6) {
			event = "InventoryConflict";
			tx.execute(
				"UPDATE object_head SET state='conflict',catalog_generation=catalog_generation+1 WHERE bucket_id=$1 AND key_bytes=$2 AND head_revision_id=$3",
				&[&lease.bucket, &lease.key, &old],
			)
			.await
			.map_err(unavailable)?;
		} else {
			event = "InventoryOlderCandidate";
		}
	} else {
		event = "InventorySuperseded";
	}
	if revision == old {
		tx.execute("UPDATE operation SET state='converged' WHERE id=$1", &[&lease.operation])
			.await
			.map_err(unavailable)?;
	}
	let payload =
		serde_json::to_vec(&serde_json::json!({"schemaVersion":1,"bucketId":lease.bucket,"revisionId":revision,"sourceId":source.id})).map_err(unavailable)?;
	crate::state::outbox::insert(
		&tx,
		&crate::state::types::Event {
			id: Uuid::new_v4(),
			producer: lease.operation,
			kind: event,
			payload: &payload,
		},
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp(),phase='inventory_merged' WHERE operation_id=$1 AND token=$2",
		&[&lease.operation, &lease.token],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}
