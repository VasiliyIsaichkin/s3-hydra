use super::{ApiError, Result};
use serde_json::{Value, json};
use std::collections::HashMap;
use tokio_postgres::GenericClient;
use uuid::Uuid;

const DIAGNOSTICS: &str = "
 SELECT s.id,s.public_revision,s.config_generation,COALESCE(c.generation,0),
  g.supported,g.unsupported,g.forbidden,g.unknown,g.last_verified,
  p.pending,p.keys,p.versions,p.uploads,
  CASE WHEN p.pending>0 THEN 'pending'
       WHEN p.complete OR peer.cleanup_state='clean' THEN 'complete' ELSE 'not_needed' END
 FROM source_connection s LEFT JOIN backend_credential c ON c.profile_id=s.credential_id
 LEFT JOIN peer_source_readiness peer ON peer.source_id=s.id
     AND peer.config_generation=s.config_generation AND peer.credential_generation=c.generation
 CROSS JOIN LATERAL (
  SELECT count(*) FILTER(WHERE e.state='supported')::text AS supported,
   count(*) FILTER(WHERE e.state='unsupported')::text AS unsupported,
   count(*) FILTER(WHERE e.state='forbidden')::text AS forbidden,
   count(*) FILTER(WHERE e.state='unknown')::text AS unknown,
   COALESCE((extract(epoch FROM max(e.verified_at))*1000000)::bigint,0) AS last_verified
  FROM capability_evidence e WHERE e.source_id=s.id
      AND e.config_generation=s.config_generation AND e.credential_generation=c.generation
 ) g
 CROSS JOIN LATERAL (
  SELECT count(*) FILTER(WHERE r.cleanup_status<>'clean') AS pending,
   COALESCE(sum(cardinality(r.temporary_keys)) FILTER(WHERE r.cleanup_status<>'clean'),0)::text AS keys,
   COALESCE(sum(cardinality(r.version_ids)) FILTER(WHERE r.cleanup_status<>'clean'),0)::text AS versions,
   COALESCE(sum(cardinality(r.upload_ids)) FILTER(WHERE r.cleanup_status<>'clean'),0)::text AS uploads,
   COALESCE(bool_or(r.cleanup_status='clean' AND r.generation=s.config_generation AND r.credential_generation=c.generation),false) AS complete
  FROM probe_run r WHERE r.source_id=s.id
 ) p
 WHERE s.id=ANY($1) AND NOT s.deleted ORDER BY s.id
";

fn revision(row: &tokio_postgres::Row) -> String {
	format!(
		"{}.{}.{}.{}",
		row.get::<_, Uuid>(1),
		row.get::<_, i64>(2),
		row.get::<_, i64>(3),
		row.get::<_, i64>(8)
	)
}

pub async fn summaries<C: GenericClient + Sync>(client: &C, ids: &[Uuid]) -> Result<Vec<Value>> {
	Ok(client
		.query(DIAGNOSTICS, &[&ids])
		.await?
		.iter()
		.map(|r| {
			json!({
				"sourceId":r.get::<_,Uuid>(0),"revision":revision(r),"supportedCount":r.get::<_,String>(4),"unsupportedCount":r.get::<_,String>(5),
				"forbiddenCount":r.get::<_,String>(6),"unknownCount":r.get::<_,String>(7),"cleanupState":r.get::<_,String>(13)
			})
		})
		.collect())
}

pub async fn get<C: GenericClient + Sync>(client: &C, id: Uuid) -> Result<Value> {
	let ids = [id];
	let row = client.query_opt(DIAGNOSTICS, &[&&ids[..]]).await?.ok_or(ApiError::new(404, "NotFound"))?;
	let facts = client
		.query(
			"SELECT operation,feature,state,to_char(verified_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),evidence_level
		 FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3
		 ORDER BY operation,feature,evidence_level LIMIT 256",
			&[&id, &row.get::<_, i64>(2), &row.get::<_, i64>(3)],
		)
		.await?;
	let mut evidence = Vec::new();
	for fact in facts {
		let native: &str = fact.get(0);
		let feature: &str = fact.get(1);
		let level = match fact.get::<_, &str>(4) {
			v @ ("documented"
			| "detected"
			| "permission_checked"
			| "configuration_read"
			| "functional_positive"
			| "functional_negative"
			| "functional_positive_negative") => v,
			"configuration_write" => "functional_positive",
			_ => "untested",
		};
		let observed = fact.get::<_, String>(3);
		let state = fact.get::<_, &str>(2);
		for &(capability, operation) in evidence_names(native, feature) {
			if evidence.len() == 256 {
				break;
			}
			evidence.push(json!({
				"capability":capability,"operation":operation,"state":state,"observedAt":observed,"evidenceLevel":level,
				"enabledState":match (native,feature) {
					("GetBucketVersioning","versioning_enabled"|"native_enabled")=>"enabled",
					("GetBucketVersioning","versioning_disabled"|"native_disabled")=>"disabled",
					("GetBucketVersioning",_)=>"unknown",
					_=>"not_applicable",
				},
				"reason":match state {
					"supported"=>"Подтверждена проверенная форма запроса",
					"unsupported"=>"Проверенная форма запроса не поддерживается",
					"forbidden"=>"Недостаточно прав для проверенной формы запроса",
					_=>"Результат проверки этой формы пока неизвестен",
				}
			}));
		}
	}
	let cleanup = row.get::<_, &str>(13);
	Ok(json!({
		"sourceId":id,"revision":revision(&row),"sourceRevision":row.get::<_,Uuid>(1),"credentialGeneration":row.get::<_,i64>(3).to_string(),
		"evidence":evidence,
		"cleanup":{"state":cleanup,"remainingObjects":row.get::<_,String>(10),"remainingVersions":row.get::<_,String>(11),
			"remainingDeleteMarkers":"0","remainingMultipartUploads":row.get::<_,String>(12),
			"reason":match cleanup {
				"pending"=>"Очистка не подтверждена. Счётчики показывают зарегистрированные данные",
				"complete"=>"Для актуального поколения имеется подтверждённая диагностика",
				_=>"В актуальном поколении очистка не запускалась",
			}}
	}))
}

fn evidence_names(operation: &str, feature: &str) -> &'static [(&'static str, &'static str)] {
	match (operation, feature) {
		("PutGetHead", "basic") => &[
			("put_object", "PutObject"),
			("get_object", "GetObject"),
			("head_object", "HeadObject"),
			("user_metadata", "PutObject"),
		],
		("GetObject", _) => &[("get_object", "GetObject")],
		("DeleteObject", _) => &[("delete_object", "DeleteObject")],
		("DeleteObjects", _) => &[("delete_version", "DeleteObjects")],
		("PutObject", "checksum_sha256_header") => &[("checksum", "PutObject")],
		("PutObject", "if_match" | "if_none_match") => &[("conditional_write", "PutObject")],
		("CompleteMultipartUpload", _) => &[("conditional_write", "CompleteMultipartUpload")],
		("Multipart", "parallel_parts_list_complete_abort") => &[("multipart_write", "CompleteMultipartUpload"), ("list_multipart", "ListParts")],
		("Multipart", _) => &[("multipart_write", "CreateMultipartUpload")],
		("MultipartChecksum", _) => &[("checksum", "UploadPart")],
		("UploadPartCopy", _) => &[("multipart_write", "UploadPartCopy")],
		("CopyObject", _) => &[("copy_object", "CopyObject")],
		("GetBucketVersioning", _) => &[("versioning", "GetBucketVersioning")],
		("Versioning", "history") => &[("list_versions", "ListObjectVersions"), ("get_version", "GetObjectVersion")],
		("Versioning", "exact_delete") => &[("delete_version", "DeleteObjectVersion")],
		("GetBucketCors", "native_policy") => &[("cors", "GetBucketCors")],
		("PutBucketCors", "native_policy") => &[("cors", "PutBucketCors")],
		("DeleteBucketCors", "native_policy") => &[("cors", "DeleteBucketCors")],
		("GetBucketLifecycleConfiguration", "native_policy") => &[("lifecycle", "GetBucketLifecycleConfiguration")],
		("PutBucketLifecycleConfiguration", "native_policy") => &[("lifecycle", "PutBucketLifecycleConfiguration")],
		("DeleteBucketLifecycle", "native_policy") => &[("lifecycle", "DeleteBucketLifecycle")],
		("GetObjectLockConfiguration", "native_policy") => &[("object_lock", "GetObjectLockConfiguration")],
		("PutObjectLockConfiguration", "native_policy") => &[("object_lock", "PutObjectLockConfiguration")],
		_ => &[],
	}
}

type BucketEvidence = (Vec<String>, Vec<String>, Vec<Value>);

// Advertise only capabilities exercised by Hydra. A recognized supported form
// in a SourceCapabilities response alone is not proof of a whole bucket feature.
const RULES: &str = "
 ('get_object','PutGetHead','basic','functional_positive'),
 ('head_object','PutGetHead','basic','functional_positive'),
 ('put_object','PutGetHead','basic','functional_positive'),
 ('user_metadata','PutGetHead','basic','functional_positive'),
 ('delete_object','DeleteObject','basic','functional_positive'),
 ('multipart_write','Multipart','parallel_parts_list_complete_abort','functional_positive'),
 ('multipart_write','Multipart','staging_preserves_current','functional_positive_negative'),
 ('list_multipart','Multipart','parallel_parts_list_complete_abort','functional_positive'),
 ('list_versions','Versioning','history','functional_positive_negative'),
 ('get_version','Versioning','history','functional_positive_negative'),
 ('delete_version','Versioning','exact_delete','functional_positive_negative'),
 ('conditional_write','PutObject','if_match','functional_positive_negative'),
 ('conditional_write','PutObject','if_none_match','functional_positive_negative')
";

pub async fn buckets<C: GenericClient + Sync>(client: &C, ids: &[Uuid]) -> Result<HashMap<Uuid, BucketEvidence>> {
	let sql = format!(
		"WITH rules(capability,operation,feature,level) AS (VALUES {RULES}),
		 selected AS MATERIALIZED (
		   SELECT b.bucket_id,b.source_id,s.config_generation,c.generation AS credential_generation
		   FROM bucket_source b JOIN source_connection s ON s.id=b.source_id
		   LEFT JOIN backend_credential c ON c.profile_id=s.credential_id
		   WHERE b.bucket_id=ANY($1) AND b.desired_enabled
		 )
		 SELECT s.bucket_id,r.capability,
		   CASE WHEN bool_and(COALESCE(e.state='supported',false)) THEN 'supported'
		        WHEN bool_or(e.state='unsupported') THEN 'unsupported'
		        WHEN bool_or(e.state='forbidden') THEN 'forbidden' ELSE 'unknown' END,
		   array_agg(DISTINCT s.source_id ORDER BY s.source_id),
		   bool_or(EXISTS(SELECT 1 FROM required_capability c
		     WHERE c.bucket_id=s.bucket_id AND c.operation=r.operation AND c.feature=r.feature))
		 FROM selected s CROSS JOIN rules r
		 LEFT JOIN capability_evidence e ON e.source_id=s.source_id AND e.config_generation=s.config_generation
		   AND e.credential_generation=s.credential_generation AND e.operation=r.operation AND e.feature=r.feature AND e.evidence_level=r.level
		 GROUP BY s.bucket_id,r.capability ORDER BY s.bucket_id,r.capability"
	);
	let mut result: HashMap<Uuid, BucketEvidence> = HashMap::new();
	for row in client.query(&sql, &[&ids]).await? {
		let id: Uuid = row.get(0);
		let capability: String = row.get(1);
		let state: &str = row.get(2);
		let entry = result.entry(id).or_default();
		if state == "supported" {
			entry.0.push(capability.clone());
		}
		if row.get::<_, bool>(4) {
			entry.1.push(capability.clone());
		}
		entry.2.push(json!({
			"capability":capability,"state":state,"sourceIds":row.get::<_,Vec<Uuid>>(3).into_iter().take(1000).collect::<Vec<_>>(),
			"reason":match state {
				"supported"=>"Все подключённые источники подтвердили проверяемую форму",
				"unsupported"=>"Есть источник с подтверждённым ограничением",
				"forbidden"=>"Для проверки одного из источников недостаточно прав",
				_=>"Для части источников нужны дополнительные свидетельства",
			}
		}));
	}
	Ok(result)
}
