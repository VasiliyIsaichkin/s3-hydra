//! Safe summaries with bounded counts; no credential or payload material.
use super::{ApiError, Result, validation as v};
use axum::http::HeaderMap;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use tokio_postgres::{GenericClient, Transaction};
use uuid::Uuid;
pub async fn status<C: GenericClient + Sync>(db: &C) -> Result<Value> {
	let r = db.query_opt("SELECT state,revision FROM hydra.s3_reconstruction", &[]).await?;
	Ok(r.map_or(
		json!({"state":"inactive","nativeWorkEnabled":true,"revision":"s3-recovery-inactive"}),
		|r| json!({"state":r.get::<_,String>(0),"nativeWorkEnabled":r.get::<_,String>(0)=="applied","revision":r.get::<_,Uuid>(1)}),
	))
}
pub async fn inert<C: GenericClient + Sync>(db: &C) -> Result<()> {
	if db.query_one("SELECT hydra.native_work_enabled()", &[]).await?.get::<_, bool>(0) {
		return Err(ApiError::new(409, "S3ReconstructionNotInert"));
	}
	Ok(())
}
pub async fn preview<C: GenericClient + Sync>(db: &C, id: Uuid) -> Result<Value> {
	let r=db.query_opt("SELECT state,revision,safe_error,(SELECT count(*) FROM (SELECT 1 FROM hydra.s3_recovery_candidate WHERE preview_id=$1 LIMIT 1001) q),(SELECT count(*) FROM (SELECT 1 FROM hydra.s3_recovery_choice WHERE preview_id=$1 AND candidate_id IS NULL LIMIT 1001) q),(SELECT count(*) FROM (SELECT 1 FROM hydra.s3_recovery_unknown_mpu WHERE preview_id=$1 LIMIT 1001) q) FROM hydra.s3_recovery_preview WHERE id=$1", &[&id]).await?;
	if let Some(r) = r {
		let counts = [r.get::<_, i64>(3), r.get(4), r.get(5)];
		return Ok(
			json!({"id":id,"state":r.get::<_,String>(0),"revision":r.get::<_,Uuid>(1),"code":r.get::<_,Option<String>>(2),"candidates":counts[0].min(1000).to_string(),"conflicts":counts[1].min(1000).to_string(),"unknownMultipart":counts[2].min(1000).to_string(),"countsLowerBound":counts.iter().any(|n|*n>1000)}),
		);
	}
	let row = db
		.query_opt("SELECT revision,phase FROM hydra.recovery_operation WHERE id=$1 AND kind='s3_preview'", &[&id])
		.await?
		.ok_or(ApiError::new(404, "NotFound"))?;
	Ok(
		json!({"id":id,"state":row.get::<_,String>(1),"revision":row.get::<_,Uuid>(0),"candidates":"0","conflicts":"0","unknownMultipart":"0","countsLowerBound":true}),
	)
}
pub(super) async fn conflict_rows<C: GenericClient + Sync>(
	db: &C,
	id: Uuid,
	after: Option<(Uuid, Vec<u8>)>,
	limit: i64,
) -> Result<Vec<(Uuid, Vec<u8>, Value)>> {
	let bucket = after.as_ref().map(|v| v.0);
	let key = after.as_ref().map(|v| &v.1);
	let rows = db
		.query(
			"SELECT q.bucket_id,q.key_bytes,q.candidate_id,q.loss_required,candidates.dto,candidates.count
		 FROM (
		   SELECT bucket_id,key_bytes,candidate_id,loss_required FROM hydra.s3_recovery_choice
		   WHERE preview_id=$1 AND (candidate_id IS NULL OR loss_required)
		    AND ($2::uuid IS NULL OR (bucket_id,key_bytes)>($2,$3::bytea))
		   ORDER BY bucket_id,key_bytes LIMIT $4
		 ) q CROSS JOIN LATERAL (
		   SELECT COALESCE(jsonb_agg(jsonb_build_object(
		     'id',c.id,'sourceId',c.source_id,'bytes',c.bytes_count::text,'deleteMarker',c.delete_marker,
		     'nativeLastModifiedUs',c.native_mtime_us::text) ORDER BY c.source_id,c.id),'[]'::jsonb) AS dto,count(*) AS count
		   FROM (SELECT id,source_id,bytes_count,delete_marker,native_mtime_us FROM hydra.s3_recovery_candidate
		    WHERE preview_id=$1 AND bucket_id=q.bucket_id AND key_bytes=q.key_bytes AND native_latest AND state='verified'
		    ORDER BY source_id,id LIMIT 33) c
		 ) candidates ORDER BY q.bucket_id,q.key_bytes",
			&[&id, &bucket, &key, &limit],
		)
		.await?;
	rows.iter()
		.map(|r| {
			if r.get::<_, i64>(5) > 32 {
				return Err(ApiError::unavailable());
			}
			let bucket: Uuid = r.get(0);
			let key: Vec<u8> = r.get(1);
			let dto = json!({"bucketId":bucket,"keyBase64":STANDARD.encode(&key),"keyDisplay":String::from_utf8_lossy(&key),
			"selectedCandidateId":r.get::<_,Option<Uuid>>(2),"lossConfirmationRequired":r.get::<_,bool>(3),"candidates":r.get::<_,Value>(4)});
			Ok((bucket, key, dto))
		})
		.collect()
}
pub async fn resolve(tx: &Transaction<'_>, headers: &HeaderMap, id: Uuid, body: &Value) -> Result<Value> {
	v::fields(
		body,
		&["previewRevision", "bucketId", "keyBase64", "candidateId", "reason"],
		&["previewRevision", "bucketId", "keyBase64", "candidateId", "reason"],
	)?;
	v::string(body, "reason", 1, 1024)?;
	inert(tx).await?;
	let current = preview(tx, id).await?;
	v::etag(headers, &current["revision"])?;
	if body["previewRevision"] != current["revision"] || !matches!(current["state"].as_str(), Some("ready" | "conflicts")) {
		return Err(ApiError::new(409, "PreviewStale"));
	}
	let bucket = v::id(body, "bucketId")?;
	let candidate = v::id(body, "candidateId")?;
	let key = STANDARD
		.decode(v::string(body, "keyBase64", 1, 2048)?)
		.ok()
		.filter(|v| !v.is_empty() && v.len() <= 1024)
		.ok_or(ApiError::invalid())?;
	let r=tx.query_opt("SELECT c.id,c.delete_marker,c.payload_sha256,c.properties FROM hydra.s3_recovery_candidate c WHERE c.id=$1 AND c.preview_id=$2 AND c.bucket_id=$3 AND c.key_bytes=$4 AND c.native_latest AND c.state='verified'", &[&candidate,&id,&bucket,&key]).await?.ok_or(ApiError::invalid())?;
	let loss:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM hydra.s3_recovery_candidate c JOIN hydra.s3_recovery_source s ON s.preview_id=c.preview_id AND s.source_id=c.source_id WHERE c.preview_id=$1 AND c.bucket_id=$2 AND c.key_bytes=$3 AND c.native_latest AND NOT c.delete_marker AND s.native_mode<>'enabled' AND c.native_version IN ('','null') AND (c.delete_marker IS DISTINCT FROM $4 OR c.payload_sha256 IS DISTINCT FROM $5 OR c.properties IS DISTINCT FROM $6))", &[&id,&bucket,&key,&r.get::<_,bool>(1),&r.get::<_,Option<Vec<u8>>>(2),&r.get::<_,Option<Value>>(3)]).await?.get(0);
	if tx
		.execute(
			"UPDATE hydra.s3_recovery_choice SET candidate_id=$4,loss_required=$5 WHERE preview_id=$1 AND bucket_id=$2 AND key_bytes=$3 AND NOT applied",
			&[&id, &bucket, &key, &candidate, &loss],
		)
		.await?
		!= 1
	{
		return Err(ApiError::new(409, "PreviewStale"));
	}
	tx.execute("UPDATE hydra.s3_recovery_preview SET state=CASE WHEN EXISTS(SELECT 1 FROM hydra.s3_recovery_choice WHERE preview_id=$1 AND candidate_id IS NULL) THEN 'conflicts' ELSE 'ready' END,revision=gen_random_uuid() WHERE id=$1", &[&id]).await?;
	preview(tx, id).await
}
