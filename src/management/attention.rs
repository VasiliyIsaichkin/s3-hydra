use super::{Result, operations};
use serde_json::{Value, json};
use tokio_postgres::GenericClient;
use uuid::Uuid;

const MAX_ITEMS: usize = 24;

// Each branch selects failures before limiting. The final merge sorts at most
// one lookahead page from each store. This projection reads no provider data.
const REPORT: &str = r#"
 WITH clock AS (
  SELECT statement_timestamp() AS observed_at
 ), operation_window(priority,since) AS (
  SELECT 0,observed_at-interval '24 hours' FROM clock
  UNION ALL SELECT 1,'-infinity'::timestamptz
 ), dirty AS MATERIALIZED (
  SELECT DISTINCT ON (r.source_id) r.source_id,
    left(COALESCE(NULLIF(s.label,''),NULLIF(s.bucket_name,''),s.id::text),128) AS label
  FROM probe_run r JOIN source_connection s ON s.id=r.source_id AND NOT s.deleted
  LEFT JOIN source_operation o ON o.id=r.operation_id
  WHERE r.cleanup_status<>'clean'
    AND (o.state IS DISTINCT FROM 'running' OR o.last_error_code IS NOT NULL OR o.report->>'cleanup'='pending')
  ORDER BY r.source_id LIMIT $1
 ), candidates(priority,resource_type,id,label,code,observed_at,retry_at) AS (
  SELECT 0,'source',source_id,label,'SourceCleanupRequired',NULL::timestamptz,NULL::timestamptz FROM dirty
  UNION ALL
  (SELECT 1,'source',s.id,left(COALESCE(NULLIF(s.label,''),NULLIF(s.bucket_name,''),s.id::text),128),
     CASE WHEN p.last_status=429 OR p.last_error_code='SlowDown' THEN 'SlowDown' ELSE 'SourceUnavailable' END,
     p.updated_at,GREATEST(p.retry_at,p.next_dispatch_at)
   FROM source_backpressure p JOIN source_connection s ON s.id=p.source_id AND s.config_generation=p.config_generation AND NOT s.deleted
   JOIN backend_credential c ON c.profile_id=s.credential_id AND c.generation=p.credential_generation AND NOT c.deleted
   WHERE p.strikes>0 AND NOT EXISTS(SELECT 1 FROM dirty d WHERE d.source_id=s.id)
   ORDER BY p.updated_at DESC,s.id LIMIT $1)
  UNION ALL
  (SELECT (p.mode<>'manual_rejoin_required')::integer,'site',s.id,left(COALESCE(NULLIF(m.name,''),NULLIF(s.name,''),s.id::text),128),
     CASE p.mode WHEN 'manual_rejoin_required' THEN 'ManualRejoinRequired' ELSE 'SiteDisconnected' END,p.last_seen,NULL
   FROM peer_state p JOIN hydra.site s ON s.id=p.remote_site_id AND NOT s.deleted
   LEFT JOIN site_metadata m ON m.id=s.id AND NOT m.deleted
   WHERE p.mode<>'connected' OR p.last_seen IS NULL OR p.last_seen<statement_timestamp()-interval '15 seconds'
   ORDER BY 1,p.last_seen DESC NULLS LAST,s.id LIMIT $1)
  UNION ALL
  (SELECT w.priority,'operation',o.id,o.kind,
     CASE o.state WHEN 'running' THEN 'OperationRetryPending' WHEN 'blocked' THEN 'OperationBlocked'
       WHEN 'partial' THEN 'OperationPartial' ELSE 'OperationFailed' END,
     o.updated_at,CASE WHEN o.state='running' THEN o.next_attempt_at END
   FROM operation_window w CROSS JOIN LATERAL (
    SELECT o.id,o.kind,o.state,o.updated_at,o.next_attempt_at
    FROM source_operation o
    LEFT JOIN source_connection s ON s.id=o.source_id AND NOT s.deleted
    LEFT JOIN backend_credential c ON c.profile_id=s.credential_id AND NOT c.deleted
    LEFT JOIN virtual_bucket b ON b.id=o.bucket_id AND NOT b.deleted
    WHERE (o.state IN ('blocked','failed','partial') OR (o.state='running' AND o.last_error_code IS NOT NULL))
      AND (o.state='running')::integer=w.priority AND o.updated_at>=w.since
      AND (o.source_id IS NULL OR s.id IS NOT NULL) AND (o.bucket_id IS NULL OR b.id IS NOT NULL)
      AND (s.credential_id IS NULL OR c.profile_id IS NOT NULL)
      AND (o.source_id IS NULL OR o.kind NOT IN ('source_create','source_update','source_diagnostics') OR (
       NOT EXISTS(SELECT 1 FROM source_operation newer
         WHERE newer.source_id=o.source_id AND newer.kind IN ('source_create','source_update','source_diagnostics')
           AND (newer.created_at,newer.id)>(o.created_at,o.id))
       AND (NOT EXISTS(SELECT 1 FROM probe_run r WHERE r.operation_id=o.id)
        OR EXISTS(SELECT 1 FROM probe_run r WHERE r.operation_id=o.id
          AND r.generation=s.config_generation AND r.credential_generation=c.generation))
      ))
    ORDER BY o.updated_at DESC,o.id LIMIT $1
   ) o ORDER BY w.priority,o.updated_at DESC,o.id LIMIT $1)
  UNION ALL
  (SELECT 0,'operation',a.id,'credential_update',
     CASE a.state WHEN 'blocked' THEN 'OperationBlocked' WHEN 'partial' THEN 'OperationPartial' ELSE 'OperationFailed' END,a.updated_at,NULL
   FROM credential_apply a JOIN backend_credential c ON c.profile_id=a.credential_id AND NOT c.deleted AND c.generation=a.target_generation
   WHERE a.state IN ('blocked','failed','partial') AND a.updated_at>=(SELECT since FROM operation_window WHERE priority=0)
   ORDER BY a.updated_at DESC,a.id LIMIT $1)
  UNION ALL
  (SELECT w.priority,'operation',o.id,o.kind,
     CASE o.phase WHEN 'blocked' THEN 'OperationBlocked' WHEN 'failed' THEN 'OperationFailed' ELSE 'OperationRetryPending' END,
     o.updated_at,CASE WHEN o.phase NOT IN ('blocked','failed') THEN o.next_attempt_at END
   FROM operation_window w CROSS JOIN LATERAL (
    SELECT o.id,o.kind,o.phase,o.updated_at,o.next_attempt_at FROM hydra.recovery_operation o
    WHERE (o.phase IN ('blocked','failed') OR (o.phase NOT IN ('complete','blocked','failed') AND o.safe_error IS NOT NULL))
      AND (o.phase NOT IN ('blocked','failed'))::integer=w.priority AND o.updated_at>=w.since AND o.local_site=$2
      AND (o.remote_site IS NULL OR EXISTS(SELECT 1 FROM hydra.site s WHERE s.id=o.remote_site AND NOT s.deleted))
    ORDER BY o.updated_at DESC,o.id LIMIT $1
   ) o ORDER BY w.priority,o.updated_at DESC,o.id LIMIT $1)
 ), top AS (
  SELECT * FROM candidates ORDER BY priority,observed_at DESC NULLS LAST,resource_type,id LIMIT $1
 )
 SELECT to_char(clock.observed_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS report_at,
    top.resource_type,top.id,top.label,top.priority,top.code,
    to_char(top.observed_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS item_at,
    CASE WHEN top.retry_at>clock.observed_at THEN to_char(top.retry_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') END AS retry_at
 FROM clock LEFT JOIN top ON true
 ORDER BY top.priority,top.observed_at DESC NULLS LAST,top.resource_type,top.id
"#;

pub async fn get<C: GenericClient + Sync>(client: &C, site: Uuid) -> Result<Value> {
	let rows = client.query(REPORT, &[&((MAX_ITEMS + 1) as i64), &site]).await?;
	let items: Vec<Value> = rows
		.iter()
		.take(MAX_ITEMS)
		.filter_map(|row| {
			let id = row.get::<_, Option<Uuid>>("id")?;
			let kind: &str = row.get("resource_type");
			let label: &str = row.get("label");
			let severity = if row.get::<_, i32>("priority") == 0 { "action_required" } else { "degraded" };
			let mut item = json!({"resourceType":kind,"resourceId":id,"label":if kind=="operation" {
				operations::public_kind(label).unwrap_or("Операция")
			} else {label},"severity":severity,"code":row.get::<_,&str>("code")});
			if let Some(at) = row.get::<_, Option<&str>>("item_at") {
				item["observedAt"] = json!(at);
			}
			if let Some(at) = row.get::<_, Option<&str>>("retry_at") {
				item["retryNotBefore"] = json!(at);
			}
			Some(item)
		})
		.collect();
	Ok(json!({"siteId":site,"observedAt":rows[0].get::<_,&str>("report_at"),"items":items,"hasMore":rows.len()>MAX_ITEMS}))
}
