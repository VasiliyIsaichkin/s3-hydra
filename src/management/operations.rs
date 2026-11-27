use super::{ApiError, Result};
use serde_json::{Value, json};
use tokio_postgres::{GenericClient, Row};
use uuid::Uuid;

// Select the bounded keyset first. The three primary keys let each branch stop
// after at most limit rows, even when one of the histories is much larger.
const IDS: &str = "
 SELECT id FROM (
   (SELECT id FROM source_operation WHERE id>$1 ORDER BY id LIMIT $2)
   UNION
   (SELECT id FROM credential_apply WHERE id>$1 ORDER BY id LIMIT $2)
   UNION
   (SELECT id FROM hydra.recovery_operation WHERE id>$1 ORDER BY id LIMIT $2)
 ) ids ORDER BY id LIMIT $2
";

pub async fn ids<C: GenericClient + Sync>(client: &C, after: Uuid, limit: i64) -> Result<Vec<Uuid>> {
	Ok(client.query(IDS, &[&after, &limit]).await?.iter().map(|r| r.get(0)).collect())
}

const OPERATIONS: &str = "
 SELECT o.id, o.kind, o.state, o.public_revision, o.created_at, o.updated_at,
        o.source_id, o.bucket_id, NULL::uuid AS remote_site, o.report->>'primarySiteId' AS primary_site,
        o.last_error_code IS NOT NULL AS retrying,
        CASE WHEN o.state='running' AND o.next_attempt_at>statement_timestamp()
          AND o.kind IN ('source_create','source_update','source_diagnostics') THEN o.next_attempt_at END AS retry_at,
        o.report->>'cleanup' AS cleanup, NULL::jsonb AS progress
 FROM source_operation o WHERE o.id=ANY($1)
 UNION ALL
 SELECT a.id, 'credential_update', a.state, a.public_revision, a.created_at, a.updated_at,
        NULL, NULL, NULL, NULL, false, NULL, NULL, NULL
 FROM credential_apply a WHERE a.id=ANY($1)
 UNION ALL
 SELECT o.id, o.kind, o.phase, o.revision, o.created_at, o.updated_at,
        NULL, NULL, o.remote_site, NULL, o.safe_error IS NOT NULL,
        CASE WHEN o.phase NOT IN ('complete','failed','blocked') AND o.next_attempt_at>statement_timestamp()
          THEN o.next_attempt_at END, NULL,
        jsonb_build_object('cleanupState',o.progress->>'cleanupState',
          'completedCount',o.progress->>'completedCount','completedBytes',o.progress->>'completedBytes',
          'totalCount',o.progress->>'totalCount','totalBytes',o.progress->>'totalBytes')
 FROM hydra.recovery_operation o WHERE o.id=ANY($1)
";

pub async fn get<C: GenericClient + Sync>(client: &C, id: Uuid) -> Result<Value> {
	rows(client, &[id]).await?.pop().ok_or(ApiError::new(404, "NotFound"))
}

pub async fn rows<C: GenericClient + Sync>(client: &C, ids: &[Uuid]) -> Result<Vec<Value>> {
	let query = format!(
		"SELECT o.*,to_char(o.created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS created,
		        to_char(o.updated_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS updated,
		        to_char(o.retry_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS retry,
		        (SELECT jsonb_agg(t.source_id ORDER BY t.source_id) FROM (
		           SELECT source_id FROM credential_apply_target WHERE apply_id=o.id AND o.kind='credential_update'
		           ORDER BY source_id LIMIT 1000
		        ) t) AS credential_sources
		 FROM ({OPERATIONS}) o ORDER BY o.id"
	);
	let rows = client.query(&query, &[&ids]).await?;
	if rows.len() > ids.len() {
		return Err(ApiError::unavailable());
	}
	rows.iter().map(operation).collect()
}

pub(super) fn public_kind(stored_kind: &str) -> Option<&str> {
	match stored_kind {
		"recovery_rescan" => Some("source_reconcile"),
		"source_create"
		| "source_update"
		| "source_diagnostics"
		| "source_attach"
		| "source_detach"
		| "source_reconcile"
		| "binding_update"
		| "bucket_policy_apply"
		| "site_primary"
		| "site_rejoin"
		| "credential_update"
		| "multipart_handoff"
		| "snapshot_export"
		| "journal_export"
		| "rejoin_journal"
		| "rejoin_snapshot"
		| "bootstrap"
		| "replacement"
		| "s3_preview"
		| "s3_apply"
		| "compaction" => Some(stored_kind),
		_ => None,
	}
}

fn operation(r: &Row) -> Result<Value> {
	let id: Uuid = r.get("id");
	let kind = public_kind(r.get("kind")).ok_or(ApiError::unavailable())?;
	let stored_state: &str = r.get("state");
	let internal: Option<Value> = r.get("progress");
	let (state, phase) = if internal.is_some() {
		let state = match stored_state {
			"queued" => "pending",
			"complete" => "succeeded",
			"failed" => "failed",
			"blocked" => "blocked",
			_ => "running",
		};
		(state, stored_state)
	} else {
		match stored_state {
			"pending" => ("pending", "accepted"),
			"succeeded" => ("succeeded", "completed"),
			"failed" | "cancelled" => ("failed", "failed"),
			"partial" => ("partial", "completed"),
			"blocked" => ("blocked", "blocked"),
			"running" => (
				"running",
				match kind {
					"source_attach" => "admission",
					"source_create" | "source_update" | "source_diagnostics" => "probing",
					"source_reconcile" => "reconciling",
					"bucket_policy_apply" => "applying",
					_ => "waiting",
				},
			),
			_ => return Err(ApiError::unavailable()),
		}
	};
	let cleanup = if let Some(progress) = &internal {
		progress["cleanupState"]
			.as_str()
			.filter(|v| matches!(*v, "not_needed" | "pending" | "running" | "complete" | "blocked"))
			.unwrap_or("not_needed")
	} else if matches!(kind, "source_create" | "source_update" | "source_diagnostics") {
		if r.get::<_, Option<&str>>("cleanup") == Some("clean") {
			"complete"
		} else {
			"pending"
		}
	} else {
		"not_needed"
	};
	let mut progress = json!({"phase":phase,"completedCount":"0","completedBytes":"0","cleanupState":cleanup});
	if let Some(value) = &internal {
		for name in ["completedCount", "completedBytes", "totalCount", "totalBytes"] {
			if let Some(raw) = value[name].as_str().filter(|v| v.parse::<u64>().is_ok_and(|n| n.to_string() == *v)) {
				progress[name] = json!(raw);
			}
		}
	}
	let mut targets = Vec::new();
	let site = r
		.get::<_, Option<Uuid>>("remote_site")
		.or_else(|| r.get::<_, Option<&str>>("primary_site").and_then(|v| v.parse().ok()));
	for (resource_type, id) in [("site", site), ("source", r.get("source_id")), ("bucket", r.get("bucket_id"))] {
		if let Some(id) = id {
			targets.push(json!({"resourceType":resource_type,"resourceId":id}));
		}
	}
	if let Some(Value::Array(sources)) = r.get::<_, Option<Value>>("credential_sources") {
		targets.extend(sources.into_iter().map(|id| json!({"resourceType":"source","resourceId":id})));
	}
	let mut value = json!({
		"id":id,"kind":kind,"state":state,"revision":r.get::<_,Uuid>("public_revision"),
		"progress":progress,"targets":targets,"createdAt":r.get::<_,String>("created"),"updatedAt":r.get::<_,String>("updated")
	});
	if let Some(retry) = r.get::<_, Option<String>>("retry") {
		value["retryNotBefore"] = json!(retry);
	}
	if state == "failed" {
		value["reason"] = json!("Операция завершилась с ошибкой");
	} else if state == "blocked" {
		value["reason"] = json!("Для продолжения операции требуется устранить блокировку");
	} else if r.get::<_, bool>("retrying") {
		value["reason"] = json!("Выполнение отложено до следующей попытки");
	}
	Ok(value)
}
