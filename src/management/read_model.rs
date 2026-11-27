use super::{ApiError, Result};
use serde_json::{Value, json};
use tokio_postgres::GenericClient;
use uuid::Uuid;

pub async fn get<C: GenericClient + Sync>(client: &C, collection: &str, id: Uuid) -> Result<Value> {
	let values = match collection {
		"sources" => sources(client, &[id]).await?,
		"buckets" => buckets(client, &[id]).await?,
		_ => return Err(ApiError::new(404, "NotFound")),
	};
	values.into_iter().next().ok_or(ApiError::new(404, "NotFound"))
}

const SOURCES: &str = "
 SELECT jsonb_build_object(
  'id',s.id,'name',COALESCE(NULLIF(s.label,''),s.bucket_name),
  'endpoint',s.endpoint,'bucketName',s.bucket_name,'region',s.region,
  'addressingStyle',CASE s.addressing_style WHEN 'virtual_host' THEN 'virtual_hosted' ELSE 'path' END,
  'verifyTls',true,'revision',s.public_revision,
  'health',CASE WHEN p.strikes>0 THEN jsonb_build_object(
   'state','degraded','checkedAt',to_char(p.updated_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),
   'reason','Источник временно ограничивает запросы либо нестабилен')
   ELSE '{\"state\":\"unknown\",\"checkedAt\":null}'::jsonb END,
  'state',CASE WHEN c.deleted THEN 'disabled' WHEN dirty.value THEN 'blocked'
    WHEN ready.value THEN 'ready' ELSE 'candidate' END,
  'applyState',CASE WHEN c.deleted OR dirty.value THEN 'blocked' WHEN ready.value THEN 'applied' ELSE 'pending' END,
  'appliedConnection',CASE WHEN s.applied_connection ?& ARRAY['endpoint','bucketName','region','addressingStyle']
    THEN jsonb_build_object(
     'endpoint',s.applied_connection->>'endpoint','bucketName',s.applied_connection->>'bucketName','region',s.applied_connection->>'region',
     'addressingStyle',CASE s.applied_connection->>'addressingStyle' WHEN 'virtual_host' THEN 'virtual_hosted' ELSE s.applied_connection->>'addressingStyle' END,
     'verifyTls',true) END,
  'backpressure',jsonb_build_object(
   'mode',CASE WHEN COALESCE(p.strikes,0)=0 THEN 'normal' WHEN p.retry_at>statement_timestamp() THEN 'limited' ELSE 'recovering' END,
   'scope','site',
   'reason',CASE WHEN p.strikes>0 THEN
    CASE WHEN p.last_status=429 OR p.last_error_code='SlowDown' THEN 'temporarily_limited' ELSE 'temporarily_unavailable' END END,
   'retryNotBefore',CASE WHEN p.strikes>0 THEN to_char(GREATEST(p.retry_at,p.next_dispatch_at) AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') END,
   'maxParallelHeadersPerInstance',CASE WHEN p.strikes>0 THEN p.max_parallel END,
   'recoverySuccesses',COALESCE(p.successes,0),'lastHttpStatus',NULLIF(p.last_status,0),'lastErrorCode',p.last_error_code)
 )
 FROM source_connection s LEFT JOIN backend_credential c ON c.profile_id=s.credential_id
 LEFT JOIN source_backpressure p ON p.source_id=s.id AND p.config_generation=s.config_generation AND p.credential_generation=c.generation
 CROSS JOIN LATERAL (
  SELECT EXISTS(SELECT 1 FROM probe_run r WHERE r.source_id=s.id AND r.cleanup_status<>'clean') AS value
 ) dirty
 CROSS JOIN LATERAL (
  SELECT s.applied_config_generation=s.config_generation AND s.applied_credential_generation=c.generation AS value
 ) ready
 WHERE s.id=ANY($1) AND NOT s.deleted ORDER BY s.id
";

pub async fn sources<C: GenericClient + Sync>(client: &C, ids: &[Uuid]) -> Result<Vec<Value>> {
	Ok(client.query(SOURCES, &[&ids]).await?.iter().map(|r| r.get(0)).collect())
}

const BUCKETS: &str = "
 SELECT jsonb_build_object('id',v.id,'name',v.client_name,'displayName',COALESCE(NULLIF(v.display_name,''),v.client_name),
  'state',CASE WHEN v.state='blocked' OR b.blocked AND b.ready=0 THEN 'blocked'
    WHEN NOT v.inventory_complete OR b.primary_count<>1 THEN
     CASE WHEN b.ready>0 AND v.state='active' THEN 'degraded' ELSE 'initializing' END
    WHEN b.ready<b.total THEN CASE WHEN b.ready=0 THEN 'blocked' ELSE 'degraded' END ELSE 'ready' END,
  'revision',v.public_revision,'policyRevision',v.policy_revision),v.capability_generation
 FROM virtual_bucket v
 CROSS JOIN LATERAL (
  SELECT count(*) AS total,count(*) FILTER(WHERE z.read_priority=0) AS primary_count,
   count(*) FILTER(WHERE z.applied_state='active' AND NOT z.compatibility_blocked AND NOT z.configuration_blocked
     AND NOT s.deleted AND NOT c.deleted AND NOT k.deleted AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at>statement_timestamp())
     AND s.applied_config_generation=s.config_generation AND s.applied_credential_generation=c.generation) AS ready,
   COALESCE(bool_or(z.compatibility_blocked OR z.configuration_blocked OR z.applied_state='blocked'),false) AS blocked
  FROM bucket_source z JOIN source_connection s ON s.id=z.source_id
  LEFT JOIN backend_credential c ON c.profile_id=s.credential_id LEFT JOIN key_material k ON k.id=c.key_material_id
  WHERE z.bucket_id=v.id AND z.desired_enabled
 ) b
 WHERE v.id=ANY($1) AND NOT v.deleted ORDER BY v.id
";

pub async fn buckets<C: GenericClient + Sync>(client: &C, ids: &[Uuid]) -> Result<Vec<Value>> {
	let rows = client.query(BUCKETS, &[&ids]).await?;
	let mut capabilities = super::capability_dto::buckets(client, ids).await?;
	rows.iter()
		.map(|r| {
			let mut value: Value = r.get(0);
			let id: Uuid = value["id"]
				.as_str()
				.ok_or(ApiError::unavailable())?
				.parse()
				.map_err(|_| ApiError::unavailable())?;
			let (available, used, decisions) = capabilities.remove(&id).unwrap_or_default();
			value["capabilities"] = json!({"revision":format!("{}.{}",value["revision"].as_str().ok_or(ApiError::unavailable())?, r.get::<_,i64>(1)),
			"available":available,"used":used,"decisions":decisions,"outageExpansion":false});
			Ok(value)
		})
		.collect()
}

// P12 retains blocked proposals with the same physical identity. The public
// path is a source ID, so prefer the effective proposal and show one stable
// blocked proposal when none is effective.
pub(super) const BINDING_ORDER: &str = "source_id,configuration_blocked,id";

pub async fn bindings<C: GenericClient + Sync>(client: &C, bucket: Uuid, ids: &[Uuid]) -> Result<Vec<Value>> {
	let rows = client
		.query(
			&format!(
				"SELECT jsonb_build_object(
		  'bucketId',b.bucket_id,'sourceId',b.source_id,'revision',b.public_revision,
		  'state',CASE b.applied_state WHEN 'pending' THEN 'candidate' WHEN 'disabled' THEN 'detached' ELSE b.applied_state END,
		  'observeExternal',b.observe_external,'readPriority',b.read_priority,
		  'desiredRevision',v.desired_revision::text,'appliedRevision',v.applied_revision::text,
		  'scanInterval',b.scan_interval_seconds::text||'s',
		  'compatibility',jsonb_build_object('blocked',b.compatibility_blocked,'missing',b.compatibility_reasons)
		 ) || CASE WHEN b.configuration_blocked THEN
		   jsonb_build_object('reason','Конфигурация источника ожидает разрешения межплощадочного конфликта')
		   ELSE '{{}}'::jsonb END
		 || CASE WHEN b.observe_external THEN jsonb_build_object('observer',jsonb_build_object(
		  'modeEpoch',b.mode_epoch::text,'phase',COALESCE(o.phase,'idle'),
		  'baselineReady',COALESCE(o.baseline_epoch=b.mode_epoch,false),
		  'checkpoint',o.cursor IS NOT NULL OR o.key_cursor IS NOT NULL OR o.version_cursor IS NOT NULL,
		  'lastSuccessfulScan',o.last_success,'nextRunAt',o.next_run_at,
		  'error',CASE WHEN o.last_error IS NOT NULL THEN 'Сверка приостановлена; будет повтор' END,
		  'objectsListed',COALESCE(o.objects_listed,0)::text,'changesConfirmed',COALESCE(o.changes_confirmed,0)::text
		 )) ELSE '{{}}'::jsonb END
		 FROM (
		   SELECT DISTINCT ON(source_id) * FROM bucket_source WHERE bucket_id=$1 AND source_id=ANY($2) ORDER BY {BINDING_ORDER}
		 ) b JOIN virtual_bucket v ON v.id=b.bucket_id
		 LEFT JOIN observation_checkpoint o ON o.binding_id=b.id AND o.mode_epoch=b.mode_epoch
		 WHERE NOT v.deleted ORDER BY b.source_id"
			),
			&[&bucket, &ids],
		)
		.await?;
	Ok(rows.iter().map(|r| r.get(0)).collect())
}
