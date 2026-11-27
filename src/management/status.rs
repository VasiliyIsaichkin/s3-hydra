use super::{ApiError, Management, Result};
use serde_json::{Value, json};
use tokio_postgres::{GenericClient, Row};
use uuid::Uuid;

const SITE_IDS: &str = "
 SELECT id FROM (
  (SELECT id FROM hydra.site WHERE id>$1 AND NOT deleted ORDER BY id LIMIT $2)
  UNION ALL
  (SELECT m.id FROM site_metadata m WHERE m.id>$1 AND NOT m.deleted
    AND NOT EXISTS(SELECT 1 FROM hydra.site s WHERE s.id=m.id) ORDER BY m.id LIMIT $2)
 ) sites ORDER BY id LIMIT $2
";

pub async fn site_ids<C: GenericClient + Sync>(client: &C, after: Uuid, limit: i64) -> Result<Vec<Uuid>> {
	Ok(client.query(SITE_IDS, &[&after, &limit]).await?.iter().map(|r| r.get(0)).collect())
}

const FRONTIERS: &str = "
 SELECT p.remote_site_id,p.remote_epoch,p.received_seq::text,p.applied_seq::text,
        p.acked_seq::text,p.remote_applied_seq::text,
        CASE WHEN p.mode='connected' AND COALESCE(p.last_seen<statement_timestamp()-interval '15 seconds',true)
             THEN 'autonomous' ELSE p.mode END AS mode,
        COALESCE(p.gate_reason,(SELECT i.pending_reason FROM inbox_event i
         WHERE i.sender_site=p.remote_site_id AND i.state<>'applied' AND i.pending_reason IS NOT NULL ORDER BY i.sequence LIMIT 1)) AS code,
        to_char(p.last_seen AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS seen,
        p.gate_revision,p.max_clock_ms
 FROM peer_state p
";

fn pending(code: Option<&str>) -> (Option<&'static str>, Option<&'static str>) {
	let Some(code) = code else { return (None, None) };
	let (code, reason) = match code {
		"MISSING_MASTER_KEY" => ("MISSING_MASTER_KEY", "Недоступен необходимый ключ шифрования"),
		"PENDING_CONFLICT" => ("PENDING_CONFLICT", "Текущая версия ожидает разрешения конфликта"),
		"ABSENCE_THRESHOLD" => ("ABSENCE_THRESHOLD", "Превышен срок автоматического возвращения площадки"),
		v if v.starts_with("PENDING_") => ("PENDING_DEPENDENCY", "Ожидаются связанные события, настройки или готовность каталога"),
		_ => ("REVIEW_REQUIRED", "Обмен приостановлен. Требуется проверка целостности журнала"),
	};
	(Some(code), Some(reason))
}

fn frontier(row: &Row) -> Value {
	let (code, reason) = pending(row.get("code"));
	json!({
		"siteId":row.get::<_,Uuid>("remote_site_id"),"epoch":row.get::<_,Option<Uuid>>("remote_epoch"),
		"receivedThrough":row.get::<_,String>(2),"appliedThrough":row.get::<_,String>(3),"remoteReceivedThrough":row.get::<_,String>(4),
		"remoteAppliedThrough":row.get::<_,String>(5),"mode":row.get::<_,&str>("mode"),"pendingCode":code,"pendingReason":reason
	})
}

async fn clock_warning<C: GenericClient + Sync>(client: &C) -> Result<bool> {
	// Clock skew is an advisory. It does not participate in admission.
	Ok(client
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM peer_state WHERE max_clock_ms>floor(extract(epoch FROM statement_timestamp())*1000)::bigint+5000)",
			&[],
		)
		.await?
		.get(0))
}

pub async fn site<C: GenericClient + Sync>(client: &C, id: Uuid, primary_fallback: Uuid) -> Result<Value> {
	sites_for_ids(client, &[id], primary_fallback)
		.await?
		.pop()
		.ok_or(ApiError::new(404, "NotFound"))
}

pub async fn sites_for_ids<C: GenericClient + Sync>(client: &C, ids: &[Uuid], primary_fallback: Uuid) -> Result<Vec<Value>> {
	let primary = crate::replication::primary::current(client, primary_fallback).await?;
	let assignment = crate::replication::primary::clock(client, primary).await?;
	let assignment = Uuid::from_slice(&assignment.action_id).map_err(|_| ApiError::unavailable())?;
	let warning = clock_warning(client).await?;
	let rows = client
		.query(
			"SELECT q.id,COALESCE(m.name,q.name),q.rostered,q.desired_revision,m.public_revision
		 FROM (
		   SELECT id,name,true AS rostered,desired_revision FROM hydra.site WHERE id=ANY($1) AND NOT deleted
		   UNION ALL SELECT id,name,false,0 FROM site_metadata m WHERE id=ANY($1) AND NOT deleted
		     AND NOT EXISTS(SELECT 1 FROM hydra.site s WHERE s.id=m.id)
		 ) q LEFT JOIN site_metadata m ON m.id=q.id AND NOT m.deleted ORDER BY q.id",
			&[&ids],
		)
		.await?;
	let peers = client.query(&format!("{FRONTIERS} WHERE p.remote_site_id=ANY($1)"), &[&ids]).await?;
	let peers: std::collections::HashMap<Uuid, &Row> = peers.iter().map(|r| (r.get(0), r)).collect();
	Ok(rows
		.iter()
		.map(|r| {
			let id: Uuid = r.get(0);
			let rostered: bool = r.get(2);
			let peer = peers.get(&id).copied();
			let seen = peer.and_then(|p| p.get::<_, Option<&str>>("seen"));
			let revision = match (rostered, r.get::<_, Option<Uuid>>(4)) {
				(true, None) => format!("v{}.{assignment}.g{}", r.get::<_, i64>(3), peer.map_or(0i64, |p| p.get("gate_revision"))),
				(true, Some(metadata)) => format!(
					"v{}.{assignment}.g{}.{metadata}",
					r.get::<_, i64>(3),
					peer.map_or(0i64, |p| p.get("gate_revision"))
				),
				(false, Some(metadata)) => metadata.to_string(),
				(false, None) => id.to_string(),
			};
			let mode = if rostered {
				peer.map_or("connected", |p| p.get("mode"))
			} else {
				"registered"
			};
			let mut site = json!({"id":id,"name":r.get::<_,&str>(1),"revision":revision,"primary":rostered&&id==primary,"lastSeenAt":seen,
			"mode":mode,"clockWarning":warning});
			if let Some(peer) = peer {
				site["replication"] = frontier(peer);
			}
			site
		})
		.collect())
}

pub async fn status<C: GenericClient + Sync>(client: &C, state: &Management) -> Result<Value> {
	let primary = crate::replication::primary::current(client, state.recovery.site).await?;
	let row = client
		.query_one(
			"SELECT epoch,last_sequence::text,to_char(statement_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),
		 NOT pg_is_in_recovery() AND current_setting('default_transaction_read_only')='off'
		  AND EXISTS(SELECT 1 FROM runtime_state WHERE installation_id=$1 AND site_id=$2 AND epoch=$3 AND NOT recovery_required),
		 hydra.native_work_enabled() AND NOT EXISTS(SELECT 1 FROM hydra.peer_join_state WHERE NOT completed)
		 FROM publication_state",
			&[&state.installation, &state.recovery.site, &state.recovery.epoch],
		)
		.await?;
	let peer_rows = client.query(&format!("{FRONTIERS} ORDER BY p.remote_site_id LIMIT 1001"), &[]).await?;
	let mut manual = false;
	let mut disconnected = false;
	let peers: Vec<Value> = peer_rows
		.iter()
		.take(1000)
		.map(|peer| {
			let dto = frontier(peer);
			manual |= dto["mode"] == "manual_rejoin_required";
			disconnected |= dto["mode"] != "connected";
			dto
		})
		.collect();
	// Read a bounded prefix. OCTET_LENGTH reads the length metadata without
	// returning payloads to the management process.
	let backlog = client
		.query_one(
			"SELECT count(*)::bigint,COALESCE(sum(bytes) FILTER(WHERE n<=1000),0)::text
		 FROM (SELECT octet_length(i.payload_bytes) AS bytes,row_number() OVER () n
		       FROM (SELECT payload_bytes FROM inbox_event WHERE state<>'applied' ORDER BY sender_site,epoch,sequence LIMIT 1001) i) bounded",
			&[],
		)
		.await?;
	let conflicts: i64 = client
		.query_one("SELECT count(*) FROM (SELECT 1 FROM peer_pending_conflict LIMIT 1001) bounded", &[])
		.await?
		.get(0);
	let limited: bool = client
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM source_backpressure p JOIN source_connection s ON s.id=p.source_id AND s.config_generation=p.config_generation
		  JOIN backend_credential c ON c.profile_id=s.credential_id AND c.generation=p.credential_generation
		  WHERE NOT s.deleted AND NOT c.deleted AND p.strikes>0)",
			&[],
		)
		.await?
		.get(0);
	let pending = backlog.get::<_, i64>(0);
	let db_writable: bool = row.get(3);
	let (readiness, reason) = if !state.lifecycle.is_serving() || !db_writable || !row.get::<_, bool>(4) {
		("blocked", Some("Локальная площадка пока не принимает запросы к S3"))
	} else if limited {
		("degraded", Some("Источники временно ограничивают отправку запросов"))
	} else if manual || disconnected || pending > 0 || conflicts > 0 || peer_rows.len() > 1000 {
		("degraded", Some("Состояние межплощадочного обмена требует внимания"))
	} else {
		("ready", None)
	};
	let warning = clock_warning(client).await?;
	let convergence = super::convergence::get(client).await?;
	let mut value = json!({
		"siteId":state.recovery.site,"revision":format!("{}.{}",row.get::<_,Uuid>(0),row.get::<_,String>(1)),
		"observedAt":row.get::<_,String>(2),"readiness":readiness,"localStore":if db_writable{"healthy"}else{"degraded"},
		"primarySiteId":state.peer_context.map(|_|primary),
		"stale":manual||disconnected||peer_rows.len()>1000,"clock":{"warning":warning},
		"replication":{"mode":if manual{"manual_rejoin_required"}else if disconnected{"autonomous"}else{"connected"},
			"pendingOperations":pending.min(1000).to_string(),"pendingBytes":backlog.get::<_,String>(1),
			"pendingConflicts":conflicts.min(1000).to_string(),"countsLowerBound":pending>1000||conflicts>1000||peer_rows.len()>1000,
			"manualReviewRequired":manual,"publishedThrough":row.get::<_,String>(1),"peers":peers,"convergence":convergence}
	});
	if let Some(reason) = reason {
		value["reason"] = json!(reason);
	}
	Ok(value)
}
