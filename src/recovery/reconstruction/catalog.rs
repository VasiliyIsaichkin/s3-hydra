use super::{apply, preview};
use crate::{
	recovery::{operations::Lease, worker::Worker},
	state::Result,
};
use uuid::Uuid;
pub(super) async fn objects(worker: &Worker, lease: &Lease, preview_id: Uuid, cursor: Uuid) -> Result<()> {
	let mut c = worker.management.recovery_pool.get().await?;
	let tx = c.transaction().await?;
	preview::lock(&tx, lease).await?;
	preview::check_inputs(&tx, preview_id).await?;
	let rows=tx.query("SELECT c.id,c.bucket_id,c.key_bytes,c.revision_id,c.logical_version_id,c.source_id,c.native_version,c.delete_marker,c.bytes_count,c.payload_sha256,c.logical_etag,c.properties,c.native_mtime_us,s.native_mode FROM hydra.s3_recovery_candidate c JOIN hydra.s3_recovery_bucket b ON b.preview_id=c.preview_id AND b.bucket_id=c.bucket_id JOIN hydra.s3_recovery_source s ON s.preview_id=c.preview_id AND s.source_id=c.source_id WHERE c.preview_id=$1 AND c.id>$2 AND c.state='verified' AND (b.import_history OR EXISTS(SELECT 1 FROM hydra.s3_recovery_choice x WHERE x.preview_id=c.preview_id AND x.candidate_id=c.id)) ORDER BY c.id LIMIT 4", &[&preview_id,&cursor]).await?;
	for r in &rows {
		let id: Uuid = r.get(0);
		let bucket: Uuid = r.get(1);
		let key: Vec<u8> = r.get(2);
		let revision: Uuid = r.get(3);
		let logical: Uuid = r.get(4);
		let source: Uuid = r.get(5);
		let native: String = r.get(6);
		let marker: bool = r.get(7);
		let modified: Option<i64> = r.get(12);
		let mode: String = r.get(13);
		let class = if mode == "enabled" || !matches!(native.as_str(), "" | "null") {
			"uuid"
		} else {
			"null"
		};
		let properties = r.get::<_, Option<serde_json::Value>>(11).unwrap_or(serde_json::json!({}));
		let hash = r.get::<_, Option<Vec<u8>>>(9);
		let etag = r.get::<_, Option<String>>(10);
		let context = serde_json::json!({"schemaVersion":1,"s3RecoveryPreview":preview_id,"effectiveVersioning":mode,"logicalVersionClass":class,"nativeTimeKnown":modified.is_some()});
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,bytes_count,sha256,logical_etag,logical_last_modified,metadata,origin_source_id,policy_context,logical_order) VALUES($1,$2,$3,sha256($3::bytea),$4,$5,$6,$7,$8,COALESCE(to_timestamp(0)+$9::bigint*interval '1 microsecond',(SELECT created_at FROM hydra.s3_recovery_preview WHERE id=$12)),$10,$11,$13,GREATEST(COALESCE($9::bigint,0),0)) ON CONFLICT(id) DO NOTHING", &[&revision,&bucket,&key,&logical,&if marker{"delete"} else {"put"},&if marker{None}else{Some(r.get::<_,i64>(8))},&hash,&etag,&modified,&properties,&source,&preview_id,&context]).await?;
		let known: bool = tx
			.query_one("SELECT EXISTS(SELECT 1 FROM object_version WHERE revision_id=$1)", &[&revision])
			.await?
			.get(0);
		if !known {
			crate::state::versions::register(&tx, revision).await?;
		}
		tx.execute("INSERT INTO operation(id,bucket_id,key_bytes,key_hash,origin_site,kind,state,request_digest,result_revision_id,policy_context) VALUES($1,$2,$3,sha256($3::bytea),$4,$5,'committed',sha256(uuid_send($1)),$6,$7) ON CONFLICT(id) DO NOTHING", &[&id,&bucket,&key,&worker.management.recovery.site,&if marker{"delete"}else{"put"},&revision,&context]).await?;
		tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,native_mtime,verified_size,verified_hash,state,last_verified,delete_outcome) SELECT $1,$2,$3,$4,c.native_etag,to_timestamp(0)+c.native_mtime_us*interval '1 microsecond',CASE WHEN c.delete_marker THEN NULL ELSE c.bytes_count END,c.payload_sha256,'verified',clock_timestamp(),CASE WHEN c.delete_marker THEN 'marker' END FROM hydra.s3_recovery_candidate c WHERE c.id=$5 ON CONFLICT DO NOTHING", &[&revision,&source,&logical,&(!native.is_empty()).then_some(native.as_str()),&id]).await?;
		let native_etag: Option<String> = tx
			.query_one("SELECT native_etag FROM hydra.s3_recovery_candidate WHERE id=$1", &[&id])
			.await?
			.get(0);
		crate::state::aliases::record(&tx, revision, source, (!native.is_empty()).then_some(native.as_str()), native_etag.as_deref()).await?;
		if marker {
			tx.execute("INSERT INTO delete_record(delete_revision,bucket_id,key_bytes,causal_frontier,required_sources,required_sites) SELECT $1,$2,$3,'{}',source_order,ARRAY[$4::uuid] FROM hydra.s3_recovery_bucket WHERE preview_id=$5 AND bucket_id=$2 ON CONFLICT DO NOTHING", &[&revision,&bucket,&key,&worker.management.recovery.site,&preview_id]).await?;
		}
		if let Some(context) = worker.management.peer_context {
			crate::replication::capture::bootstrap_object(&tx, context, revision).await?;
		}
	}
	apply::save(
		&tx,
		lease,
		if rows.is_empty() { "heads" } else { "objects" },
		rows.last().map(|r| r.get(0)).unwrap_or(Uuid::nil()),
	)
	.await?;
	crate::state::commit(tx).await
}
pub(super) async fn heads(worker: &Worker, lease: &Lease, preview_id: Uuid) -> Result<()> {
	let mut c = worker.management.recovery_pool.get().await?;
	let tx = c.transaction().await?;
	preview::lock(&tx, lease).await?;
	preview::check_inputs(&tx, preview_id).await?;
	let rows=tx.query("SELECT x.bucket_id,x.key_bytes,c.revision_id,c.delete_marker,b.import_history FROM hydra.s3_recovery_choice x JOIN hydra.s3_recovery_candidate c ON c.id=x.candidate_id JOIN hydra.s3_recovery_bucket b ON b.preview_id=x.preview_id AND b.bucket_id=x.bucket_id WHERE x.preview_id=$1 AND NOT x.applied ORDER BY x.bucket_id,x.key_bytes LIMIT 8", &[&preview_id]).await?;
	for r in &rows {
		let bucket: Uuid = r.get(0);
		let key: Vec<u8> = r.get(1);
		let revision: Uuid = r.get(2);
		let marker: bool = r.get(3);
		tx.execute("INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state,catalog_generation,causal_frontier) VALUES($1,$2,sha256($2::bytea),$3,$4,1,ARRAY[$3::uuid]) ON CONFLICT(bucket_id,key_bytes) DO UPDATE SET head_revision_id=excluded.head_revision_id,state=excluded.state,causal_frontier=excluded.causal_frontier WHERE object_head.head_revision_id=excluded.head_revision_id", &[&bucket,&key,&revision,&if marker{"deleted"}else{"live"}]).await?;
		crate::state::versions::select_null(&tx, bucket, &key, revision).await?;
		if !r.get::<_, bool>(4) {
			tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,native_mtime,verified_size,verified_hash,state,last_verified,delete_outcome) SELECT r.id,c.source_id,r.logical_version_id,NULLIF(c.native_version,''),c.native_etag,to_timestamp(0)+c.native_mtime_us*interval '1 microsecond',CASE WHEN c.delete_marker THEN NULL ELSE c.bytes_count END,c.payload_sha256,'verified',clock_timestamp(),CASE WHEN c.delete_marker THEN 'marker' END FROM hydra.s3_recovery_candidate c JOIN object_revision r ON r.id=$1 WHERE c.preview_id=$2 AND c.bucket_id=r.bucket_id AND c.key_bytes=r.key_bytes AND c.native_latest AND c.state='verified' AND c.delete_marker=(r.kind='delete') AND c.payload_sha256 IS NOT DISTINCT FROM r.sha256 AND (c.delete_marker OR c.properties=r.metadata) ON CONFLICT(revision_id,source_id) DO NOTHING", &[&revision,&preview_id]).await?;
		}
		tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,state) SELECT r.id,b.source_id,r.logical_version_id,'missing' FROM object_revision r JOIN bucket_source b ON b.bucket_id=r.bucket_id WHERE r.id=$1 AND b.desired_enabled ON CONFLICT DO NOTHING", &[&revision]).await?;
		tx.execute("INSERT INTO repair_job(id,revision_id,destination_source_id,kind,work_origin) SELECT gen_random_uuid(),revision_id,source_id,$2,'incoming' FROM replica_state WHERE revision_id=$1 AND state='missing' ON CONFLICT DO NOTHING", &[&revision,&if marker{"delete"}else{"repair"}]).await?;
		if let Some(context) = worker.management.peer_context {
			crate::replication::capture::bootstrap_object(&tx, context, revision).await?;
		}
		tx.execute(
			"UPDATE hydra.s3_recovery_choice SET applied=true WHERE preview_id=$1 AND bucket_id=$2 AND key_bytes=$3",
			&[&preview_id, &bucket, &key],
		)
		.await?;
	}
	apply::save(&tx, lease, if rows.is_empty() { "baseline" } else { "heads" }, Uuid::nil()).await?;
	crate::state::commit(tx).await
}
