//! Safe recovery DTOs. Raw manifests, chunks and credential envelopes are private.
use super::{ApiError, Management, Result, auth, validation as v};
use crate::recovery::operations::{self, Enqueue};
use axum::{http::HeaderMap, response::Response};
use serde_json::{Value, json};
use tokio_postgres::GenericClient;
use uuid::Uuid;
pub async fn operation<C: GenericClient + Sync>(db: &C, id: Uuid) -> Result<Option<Value>> {
	let row=db.query_opt("SELECT kind,phase,progress,safe_error,revision,to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),remote_site FROM hydra.recovery_operation WHERE id=$1",&[&id]).await?;
	let Some(r) = row else { return Ok(None) };
	let phase: String = r.get(1);
	let internal: Value = r.get(2);
	let decimal = |name: &str| -> Result<Option<String>> {
		let Some(value) = internal.get(name) else { return Ok(None) };
		let raw = value.as_str().ok_or(ApiError::unavailable())?;
		let number = raw.parse::<u64>().map_err(|_| ApiError::unavailable())?;
		if raw != number.to_string() {
			return Err(ApiError::unavailable());
		}
		Ok(Some(raw.into()))
	};
	// Semantic snapshot retention and job completion are not fixture/S3 cleanup.
	let cleanup = internal
		.get("cleanupState")
		.and_then(Value::as_str)
		.filter(|v| matches!(*v, "not_needed" | "pending" | "running" | "complete" | "blocked"))
		.unwrap_or("not_needed");
	let mut progress = json!({"phase":phase,"completedCount":decimal("completedCount")?.unwrap_or("0".into()),"completedBytes":decimal("completedBytes")?.unwrap_or("0".into()),"cleanupState":cleanup});
	for name in ["totalCount", "totalBytes"] {
		if let Some(value) = decimal(name)? {
			progress[name] = json!(value);
		}
	}
	let remote: Option<Uuid> = r.get(7);
	let targets = remote.map(|id| vec![json!({"resourceType":"site","resourceId":id})]).unwrap_or_default();
	let mut value = json!({"id":id,"kind":r.get::<_,String>(0),"state":match phase.as_str(){"queued"=>"pending","complete"=>"succeeded","failed"=>"failed","blocked"=>"blocked",_=>"running"},"progress":progress,"targets":targets,"revision":r.get::<_,Uuid>(4),"createdAt":r.get::<_,String>(5),"updatedAt":r.get::<_,String>(6)});
	if let Some(code) = r.get::<_, Option<String>>(3) {
		value["reason"] = json!(format!("Операция ожидает восстановления: {code}"));
	}
	Ok(Some(value))
}
const SNAPSHOT_SELECT: &str = "SELECT id,site_id,recipient_site_id,epoch,barrier::text,lifecycle,direction,retained_bytes::text,source_generation::text,safe_error,to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),public_revision FROM hydra.snapshot_manifest";
fn snapshot_row(r: &tokio_postgres::Row) -> Value {
	json!({
		"id":r.get::<_,Uuid>(0), "sourceSiteId":r.get::<_,Uuid>(1),
		"recipientSiteId":r.get::<_,Option<Uuid>>(2),"journalEpoch":r.get::<_,Uuid>(3),
		"barrierSequence":r.get::<_,String>(4),"state":r.get::<_,String>(5),"direction":r.get::<_,String>(6),
		"retainedBytes":r.get::<_,String>(7),"sourceGeneration":r.get::<_,Option<String>>(8),
		"code":r.get::<_,Option<String>>(9),"createdAt":r.get::<_,String>(10),"revision":r.get::<_,Uuid>(11)
	})
}
pub async fn snapshot<C: GenericClient + Sync>(db: &C, id: Uuid) -> Result<Value> {
	let row = db
		.query_opt(&format!("{SNAPSHOT_SELECT} WHERE id=$1"), &[&id])
		.await?
		.ok_or(ApiError::new(404, "NotFound"))?;
	Ok(snapshot_row(&row))
}
pub(super) async fn snapshot_rows<C: GenericClient + Sync>(db: &C, after: Uuid, limit: i64) -> Result<Vec<(Uuid, Value)>> {
	let rows = db
		.query(&format!("{SNAPSHOT_SELECT} WHERE id>$1 ORDER BY id LIMIT $2"), &[&after, &limit])
		.await?;
	Ok(rows.iter().map(|row| (row.get(0), snapshot_row(row))).collect())
}
pub async fn options<C: GenericClient + Sync>(db: &C, state: &Management, remote: Uuid) -> Result<Value> {
	let site = super::status::site(db, remote, state.recovery.site).await?;
	if site["mode"] == "registered" {
		return Err(super::sites::peer_not_configured());
	}
	let pending: i64 = db
		.query_one(
			"SELECT count(*) FROM (SELECT 1 FROM operation WHERE state IN ('prepared','indeterminate','metadata_committed') LIMIT 1001) q",
			&[],
		)
		.await?
		.get(0);
	let epoch_known:bool=db.query_one("SELECT EXISTS(SELECT 1 FROM peer_state WHERE remote_site_id=$1 AND remote_epoch IS NOT NULL AND COALESCE(gate_reason,'') NOT IN ('RETAINED_GAP','JOURNAL_EPOCH_MISMATCH','HASH_CONFLICT','PUBLISHED_PREFIX_ROLLBACK','BELOW_RETAINED_FLOOR'))",&[&remote]).await?.get(0);
	Ok(
		json!({"siteId":remote,"siteRevision":site["revision"],"mode":site["mode"],"manualReviewAfter":format!("{}s",state.rejoin_after.as_secs()),"localPendingCount":pending.min(1000).to_string(),"localPendingCountLowerBound":pending>1000,"options":[{"choice":"journal","available":epoch_known,"reason":if epoch_known{"Остаток журнала и эпоха будут повторно проверены перед применением"}else{"Нужна подтверждённая непрерывная история подходящей эпохи"},"preservesLocalPending":true},{"choice":"snapshot","available":state.peer_context.is_some() && remote!=state.recovery.site,"reason":"Снимок сохраняет локальную работу; завершение требует полного обхода S3","preservesLocalPending":true}]}),
	)
}
pub async fn compaction<C: GenericClient + Sync>(db: &C, state: &Management) -> Result<Value> {
	let r = db
		.query_one(
			"SELECT (SELECT COALESCE(sum(retained_bytes),0)::text FROM hydra.snapshot_manifest),(SELECT count(*) FROM (SELECT 1 FROM hydra.snapshot_pin LIMIT 1001) q),(SELECT count(*) FROM (SELECT 1 FROM hydra.compact_event_identity LIMIT 1001) q)",
			&[],
		)
		.await?;
	let retention = state.recovery_options.safe_replay_retention.as_secs();
	let bytes: String = r.get(0);
	let pins = r.get::<_, i64>(1).min(1000);
	let identities = r.get::<_, i64>(2).min(1000);
	let lower = r.get::<_, i64>(1) > 1000 || r.get::<_, i64>(2) > 1000;
	let revision = format!("gc-{retention}-{bytes}-{pins}-{identities}-{lower}");
	Ok(
		json!({"retention":format!("{retention}s"),"retainedSnapshotBytes":bytes,"pins":pins.to_string(),"compactIdentities":identities.to_string(),"countsLowerBound":lower,"revision":revision}),
	)
}
pub async fn mutate(state: &Management, headers: &HeaderMap, path: &[&str], mut body: Value) -> Result<Response> {
	let idem = headers
		.get("idempotency-key")
		.and_then(|v| v.to_str().ok())
		.and_then(|s| Uuid::parse_str(s).ok())
		.ok_or(ApiError::new(400, "IdempotencyKeyRequired"))?;
	let scope = format!("POST /api/v1/{}", path.join("/"));
	let canonical = serde_json::to_vec(&(&scope, headers.get("if-match").and_then(|s| s.to_str().ok()), &body)).map_err(|_| ApiError::invalid())?;
	let mut client = state.pool.get().await?;
	let generation = client.projection_generation().ok_or(ApiError::unavailable())?;
	let tx = client.transaction().await?;
	super::audit::guard(&tx).await?;
	let user = auth::session(&*tx, headers).await?;
	if !user.full {
		return Err(ApiError::new(403, "Forbidden"));
	}
	auth::origin(state, headers)?;
	auth::check_csrf(&user, headers)?;
	super::idempotency::expire(&tx, user.user, &scope, idem).await?;
	if let Some(old) = tx
		.query_opt(
			"SELECT request_hash,digest_key_id,response,response_status FROM management_idempotency WHERE actor_id=$1 AND endpoint_scope=$2 AND idempotency_key=$3",
			&[&user.user, &scope, &idem.to_string()],
		)
		.await?
	{
		if old.get::<_, Vec<u8>>(0) != state.keyring.request_digest(old.get(1), &canonical)? {
			return Err(ApiError::new(409, "IdempotencyConflict"));
		}
		let status = old.get::<_, i32>(3) as u16;
		return if status == 202 {
			auth::accepted(old.get(2))
		} else {
			Ok(auth::response(status, old.get(2)))
		};
	}
	let mut id = Uuid::new_v4();
	let mut immediate = None;
	let (kind, remote) = match path {
		["recovery", "s3", "previews"] => {
			crate::recovery::reconstruction::validate_preview(&body).map_err(|_| ApiError::invalid())?;
			super::s3_recovery::inert(&*tx).await?;
			v::etag(headers, &super::s3_recovery::status(&*tx).await?["revision"])?;
			("s3_preview", None)
		}
		["recovery", "s3", "previews", raw, "apply"] => {
			v::fields(
				&body,
				&["previewRevision", "confirmUnversionedLoss", "reason"],
				&["previewRevision", "confirmUnversionedLoss", "reason"],
			)?;
			v::string(&body, "reason", 1, 1024)?;
			let preview = Uuid::parse_str(raw).map_err(|_| ApiError::invalid())?;
			let current = super::s3_recovery::preview(&*tx, preview).await?;
			v::etag(headers, &current["revision"])?;
			super::s3_recovery::inert(&*tx).await?;
			if body["previewRevision"] != current["revision"] || current["state"] != "ready" {
				return Err(ApiError::new(409, "PreviewStale"));
			}
			let confirmed = body["confirmUnversionedLoss"].as_bool().ok_or(ApiError::invalid())?;
			if !confirmed
				&& tx
					.query_one(
						"SELECT EXISTS(SELECT 1 FROM hydra.s3_recovery_choice WHERE preview_id=$1 AND loss_required)",
						&[&preview],
					)
					.await?
					.get::<_, bool>(0)
			{
				return Err(ApiError::new(409, "LossConfirmationRequired")
					.reason("Разные неверсионируемые копии будут заменены выбранными bytes; подтвердите потерю проигравшего содержимого".into()));
			}
			body["previewId"] = json!(preview);
			("s3_apply", None)
		}
		["recovery", "s3", "previews", raw, "resolutions"] => {
			id = Uuid::parse_str(raw).map_err(|_| ApiError::invalid())?;
			immediate = Some(super::s3_recovery::resolve(&tx, headers, id, &body).await?);
			("s3_preview", None)
		}
		["snapshots"] => {
			v::fields(&body, &["recipientSiteId", "reason"], &["recipientSiteId", "reason"])?;
			v::string(&body, "reason", 1, 1024)?;
			("snapshot_export", Some(v::id(&body, "recipientSiteId")?))
		}
		["sites", raw, "rejoin"] => {
			v::fields(&body, &["choice", "siteRevision", "reason"], &["choice", "siteRevision", "reason"])?;
			v::string(&body, "reason", 1, 1024)?;
			let remote = Uuid::parse_str(raw).map_err(|_| ApiError::invalid())?;
			let old = options(&*tx, state, remote).await?;
			v::etag(headers, &old["siteRevision"])?;
			if body["siteRevision"] != old["siteRevision"] {
				return Err(ApiError::new(412, "PreconditionFailed"));
			}
			let choice = body["choice"].as_str().ok_or(ApiError::invalid())?;
			if !matches!(choice, "journal" | "snapshot") {
				return Err(ApiError::invalid());
			}
			let available = old["options"]
				.as_array()
				.ok_or(ApiError::unavailable())?
				.iter()
				.any(|v| v["choice"] == choice && v["available"] == true);
			if !available {
				return Err(ApiError::new(409, "RejoinUnavailable"));
			}
			(if choice == "snapshot" { "rejoin_snapshot" } else { "rejoin_journal" }, Some(remote))
		}
		["sites", raw, "replacement"] => {
			let old = Uuid::parse_str(raw).map_err(|_| ApiError::invalid())?;
			let current = super::status::site(&*tx, old, state.recovery.site).await?;
			v::etag(headers, &current["revision"])?;
			if old == state.recovery.site || old == crate::replication::primary::current(&*tx, state.recovery.site).await? {
				return Err(ApiError::new(409, "PrimaryReassignmentRequired"));
			}
			("replacement", Some(old))
		}
		["recovery", "compaction"] => {
			v::fields(&body, &["reason"], &["reason"])?;
			v::string(&body, "reason", 1, 1024)?;
			("compaction", None)
		}
		_ => return Err(ApiError::new(404, "NotFound")),
	};
	if kind != "compaction" && !kind.starts_with("s3_") && state.peer_context.is_none() {
		return Err(ApiError::new(409, "PeerBootstrapRequired"));
	}
	if immediate.is_none() {
		operations::enqueue_in(
			&tx,
			&Enqueue {
				id,
				local: state.recovery.site,
				remote,
				kind: kind.into(),
				expected_generation: generation,
				decision_generation: tx
					.query_one(
						"SELECT COALESCE((SELECT decision_generation FROM hydra.recovery_operation WHERE local_site=$1 ORDER BY decision_generation DESC LIMIT 1),0)+1::bigint",
						&[&state.recovery.site],
					)
					.await?
					.get(0),
				body: body.clone(),
			},
		)
		.await?;
	}
	if kind == "replacement" {
		super::replacement::register(&tx, state, id, remote.ok_or(ApiError::invalid())?, &body).await?;
	}
	let status = if immediate.is_some() { 200 } else { 202 };
	let result = if let Some(value) = immediate {
		value
	} else {
		operation(&*tx, id).await?.ok_or(ApiError::unavailable())?
	};
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result,operation_id) VALUES($1,'ui_user',$2,$3,$4,$5,$6)",
		&[
			&Uuid::new_v4(),
			&user.user,
			&kind,
			&vec![id],
			&if status == 202 { "accepted" } else { "success" },
			&(status == 202).then_some(id),
		],
	)
	.await?;
	let digest = state.keyring.request_digest(state.keyring.active, &canonical)?;
	tx.execute("INSERT INTO management_idempotency(actor_id,endpoint_scope,idempotency_key,request_hash,result_ref,expires_at,digest_key_id,response,response_status) VALUES($1,$2,$3,$4,$5,clock_timestamp()+interval '24 hours',$6,$7,$8)",&[&user.user,&scope,&idem.to_string(),&digest,&id,&state.keyring.active,&result,&(status as i32)]).await?;
	crate::state::commit(tx).await?;
	if status == 202 {
		auth::accepted(result)
	} else {
		Ok(auth::response(status, result))
	}
}
