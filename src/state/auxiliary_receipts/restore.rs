use crate::state::{Result, StateError};
use serde_json::Value;
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(super) async fn one(tx: &Transaction<'_>, kind: &str, subject: Uuid, source: Uuid, ordinal: i64, scope: &Value, value: &Value) -> Result<bool> {
	let phase = value["phase"].as_str().ok_or(StateError::Peer("NATIVE_AUX_RECEIPT_FORMAT"))?;
	let error = value.get("error").and_then(Value::as_str);
	let changed = match kind {
		"create" => {
			if !matches!(phase, "open" | "rejected" | "indeterminate") {
				return Err(StateError::Peer("NATIVE_AUX_RECEIPT_PHASE"));
			}
			let native = value["nativeUpload"].as_str();
			if phase == "open" && native.is_none_or(|s| s.is_empty() || s.len() > 8192) {
				return Err(StateError::Peer("NATIVE_AUX_RECEIPT_FORMAT"));
			}
			tx.execute("UPDATE multipart_source s SET native_upload_id=COALESCE(s.native_upload_id,$4),state=CASE WHEN u.state='creating' AND u.generation=0 THEN $5 WHEN $5='rejected' THEN 'rejected' WHEN $4::text IS NOT NULL THEN 'abort_pending' ELSE 'cleanup_unknown' END,last_error=$6,updated_at=clock_timestamp() FROM multipart_upload u WHERE s.upload_id=$1 AND s.source_id=$2 AND s.generation=$3 AND u.logical_upload_id=s.upload_id AND s.native_upload_id IS NULL AND s.state IN ('create_dispatched','cleanup_unknown','indeterminate')", &[&subject,&source,&ordinal,&native,&phase,&error]).await?
		}
		"part" => {
			if !matches!(phase, "received" | "rejected" | "indeterminate") {
				return Err(StateError::Peer("NATIVE_AUX_RECEIPT_PHASE"));
			}
			let etag = value["etag"].as_str();
			if phase == "received" && etag.is_none_or(|s| s.is_empty() || s.len() > 8192) {
				return Err(StateError::Peer("NATIVE_AUX_RECEIPT_FORMAT"));
			}
			// Raw part truth is restored even after revoke. This grants no logical
			// acceptance; existing client authorization/lease checks still own it.
			let n=tx.execute("UPDATE multipart_part_native SET state=$4,native_etag=$5,last_error=$6,updated_at=clock_timestamp() WHERE write_id=$1 AND source_id=$2 AND upload_generation=$3 AND state IN ('prepared','dispatched','indeterminate')", &[&subject,&source,&scope_i64(scope,"uploadGeneration")?,&phase,&etag,&error]).await?;
			if phase == "received" && n > 0 {
				let sha = value["sha256"].clone();
				if sha
					.as_array()
					.is_some_and(|v| v.len() == 32 && v.iter().all(|x| x.as_u64().is_some_and(|n| n <= 255)))
				{
					tx.execute("UPDATE multipart_source s SET native_part_etags=jsonb_set(s.native_part_etags,ARRAY[w.part_number::text],jsonb_build_object('generation',w.generation,'etag',$3::text,'size',w.expected_length,'sha256',$4::jsonb)),updated_at=clock_timestamp() FROM multipart_part_write w,multipart_upload u,multipart_part_native n WHERE w.id=$1 AND n.write_id=w.id AND n.source_id=$2 AND s.source_id=n.source_id AND s.upload_id=w.upload_id AND s.generation=n.upload_generation AND s.native_upload_id=n.native_upload_id AND s.state='open' AND u.logical_upload_id=w.upload_id AND u.state IN ('open','paused') AND u.generation=w.session_generation AND u.owner_epoch=w.owner_epoch AND w.state IN ('validated','accepted') AND COALESCE((s.native_part_etags->w.part_number::text->>'generation')::bigint,0)<=w.generation", &[&subject,&source,&etag,&sha]).await?;
				}
			}
			n
		}
		"abort" => {
			if !matches!(phase, "aborted" | "cleanup_blocked" | "abort_pending") {
				return Err(StateError::Peer("NATIVE_AUX_RECEIPT_PHASE"));
			}
			tx.execute("UPDATE multipart_source SET state=$4,last_error=$5,lease_owner=NULL,lease_until=NULL,next_attempt_at=clock_timestamp()+interval '5 seconds',updated_at=clock_timestamp() WHERE upload_id=$1 AND source_id=$2 AND generation=$3 AND native_upload_id=$6 AND lease_token=$7 AND state='cleanup_leased'", &[&subject,&source,&scope_i64(scope,"uploadGeneration")?,&phase,&error,&scope["nativeUpload"].as_str(),&ordinal]).await?
		}
		"policy" => {
			if !matches!(phase, "succeeded" | "rejected" | "unknown") {
				return Err(StateError::Peer("NATIVE_AUX_RECEIPT_PHASE"));
			}
			tx.execute("UPDATE native_policy_attempt SET state=$3,outcome=jsonb_build_object('code',$4::text),finished_at=clock_timestamp() WHERE id=$1 AND source_id=$2 AND state IN ('dispatched','unknown')", &[&subject,&source,&phase,&error]).await?
		}
		_ => return Err(StateError::Peer("NATIVE_AUX_RECEIPT_KIND")),
	};
	// A matching already-finalized row is safe to acknowledge. An orphan stays
	// durable and pins cleanup; a snapshot importer must not silently discard it.
	if changed > 0 {
		return Ok(true);
	}
	let exists = match kind {
		"create" | "abort" => tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM multipart_source WHERE upload_id=$1 AND source_id=$2)",
				&[&subject, &source],
			)
			.await?
			.get(0),
		"part" => tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM multipart_part_native WHERE write_id=$1 AND source_id=$2)",
				&[&subject, &source],
			)
			.await?
			.get(0),
		"policy" => tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM native_policy_attempt WHERE id=$1 AND source_id=$2)",
				&[&subject, &source],
			)
			.await?
			.get(0),
		_ => false,
	};
	Ok(exists)
}
fn scope_i64(value: &Value, key: &str) -> Result<i64> {
	value[key].as_i64().ok_or(StateError::Peer("NATIVE_AUX_SCOPE"))
}
