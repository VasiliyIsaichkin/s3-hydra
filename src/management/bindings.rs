use super::{ApiError, Management, Result, auth, validation as v};
use axum::{http::HeaderMap, response::Response};
use serde_json::Value;
use tokio_postgres::Transaction;
use uuid::Uuid;

pub async fn get<C: tokio_postgres::GenericClient + Sync>(tx: &C, bucket: Uuid, source: Uuid) -> Result<Value> {
	super::read_model::bindings(tx, bucket, &[source])
		.await?
		.pop()
		.ok_or(ApiError::new(404, "NotFound"))
}

pub fn priority(value: &Value) -> Result<Option<i32>> {
	if value.is_null() {
		return Ok(None);
	}
	Ok(Some(
		value.as_i64().filter(|n| (0..=i32::MAX as i64).contains(n)).ok_or(ApiError::invalid())? as i32
	))
}

pub(super) fn scan_interval(value: &Value) -> Result<i64> {
	let value = value.as_str().filter(|s| !s.ends_with("ms")).ok_or(ApiError::invalid())?;
	let duration =
		crate::runtime::config::positive_duration(serde::de::value::StrDeserializer::<serde::de::value::Error>::new(value)).map_err(|_| ApiError::invalid())?;
	let seconds = duration.as_secs();
	if seconds == 0 || seconds > 31536000 {
		return Err(ApiError::invalid());
	}
	Ok(seconds as i64)
}

pub(super) async fn initialize(tx: &Transaction<'_>, binding: Uuid) -> Result<()> {
	tx.execute(
		"INSERT INTO observation_checkpoint(source_id,binding_id,config_generation,credential_generation,scan_id,baseline,mode_epoch,next_run_at)
	 SELECT b.source_id,b.id,s.config_generation,c.generation,$2,'{\"schemaVersion\":1}',b.mode_epoch,clock_timestamp()
	 FROM bucket_source b JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id
	 WHERE b.id=$1 ON CONFLICT(source_id) DO UPDATE SET binding_id=excluded.binding_id,
	 config_generation=excluded.config_generation,credential_generation=excluded.credential_generation,scan_id=excluded.scan_id,
	 baseline=excluded.baseline,mode_epoch=excluded.mode_epoch,next_run_at=excluded.next_run_at,baseline_epoch=NULL,phase='idle',
	 stage='current',cursor=NULL,key_cursor=NULL,version_cursor=NULL,lease_owner=NULL,lease_until=NULL,lease_token=observation_checkpoint.lease_token+1
	 WHERE observation_checkpoint.mode_epoch<excluded.mode_epoch",
		&[&binding, &Uuid::new_v4()],
	)
	.await?;
	Ok(())
}

async fn effective_binding(tx: &Transaction<'_>, bucket: Uuid, source: Uuid) -> Result<Uuid> {
	let row = tx
		.query_opt(
			"SELECT id FROM bucket_source WHERE bucket_id=$1 AND source_id=$2 AND NOT configuration_blocked AND desired_enabled",
			&[&bucket, &source],
		)
		.await?
		.ok_or(ApiError::new(409, "SourceAlreadyDetached"))?;
	Ok(row.get(0))
}

pub async fn mutate(state: &Management, headers: &HeaderMap, bucket: Uuid, source: Uuid, reconcile: bool, body: Value) -> Result<Response> {
	let idem = headers
		.get("idempotency-key")
		.and_then(|h| h.to_str().ok())
		.and_then(|s| Uuid::parse_str(s).ok())
		.ok_or(ApiError::new(400, "IdempotencyKeyRequired"))?;
	let scope = format!(
		"{} /api/v1/buckets/{bucket}/sources/{source}{}",
		if reconcile { "POST" } else { "PATCH" },
		if reconcile { "/reconcile" } else { "" }
	);
	let canonical =
		serde_json::to_vec(&(state.installation, &scope, headers.get("if-match").and_then(|h| h.to_str().ok()), &body)).map_err(|_| ApiError::invalid())?;
	let mut client = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
	let tx = client.transaction().await?;
	super::audit::guard(&tx).await?;
	let current = auth::session(&*tx, headers).await?;
	if !current.full {
		return Err(ApiError::new(403, "Forbidden"));
	}
	auth::check_csrf(&current, headers)?;
	super::idempotency::expire(&tx, current.user, &scope, idem).await?;
	if let Some(row) = tx
		.query_opt(
			"SELECT request_hash,digest_key_id,response,response_status FROM management_idempotency WHERE actor_id=$1 AND endpoint_scope=$2 AND idempotency_key=$3",
			&[&current.user, &scope, &idem.to_string()],
		)
		.await?
	{
		if row.get::<_, Vec<u8>>(0) != state.keyring.request_digest(row.get(1), &canonical)? {
			return Err(ApiError::new(409, "IdempotencyConflict"));
		}
		let status = row.get::<_, i32>(3) as u16;
		return if status == 202 {
			auth::accepted(row.get(2))
		} else {
			Ok(auth::response(status, row.get(2)))
		};
	}
	// Same bucket guard used by admission/first-use. No network I/O under this lock.
	tx.query_opt("SELECT id FROM virtual_bucket WHERE id=$1 AND NOT deleted FOR UPDATE", &[&bucket])
		.await?
		.ok_or(ApiError::new(404, "NotFound"))?;
	let old = get(&*tx, bucket, source).await?;
	v::etag(headers, &old["revision"])?;
	let binding = effective_binding(&tx, bucket, source).await?;
	initialize(&tx, binding).await?;
	let (status, result): (i32, Value) = if reconcile {
		v::fields(&body, &[], &[])?;
		let pending = tx
			.query_one(
				"SELECT requested_operation FROM observation_checkpoint WHERE binding_id=$1 FOR UPDATE",
				&[&binding],
			)
			.await?
			.get::<_, Option<Uuid>>(0);
		let op = if let Some(op) = pending {
			op
		} else {
			let op = Uuid::new_v4();
			tx.execute(
				"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_reconcile','running')",
				&[&op, &source, &bucket],
			)
			.await?;
			tx.execute(
				"UPDATE observation_checkpoint SET next_run_at=clock_timestamp(),requested_operation=$2 WHERE binding_id=$1",
				&[&binding, &op],
			)
			.await?;
			op
		};
		(202, super::sources::operation(&*tx, op).await?)
	} else {
		v::fields(&body, &["observeExternal", "readPriority", "scanInterval"], &[])?;
		if body.as_object().is_none_or(|o| o.is_empty()) {
			return Err(ApiError::invalid());
		}
		let read = match body.get("readPriority") {
			Some(value) => priority(value)?,
			None => priority(&old["readPriority"])?,
		};
		if read != Some(0) && old["readPriority"] == 0 {
			return Err(ApiError::new(409, "PrimaryRequired").reason("Сначала назначьте другой primary S3".into()));
		}
		if read == Some(0) {
			tx.execute(
				"UPDATE bucket_source SET read_priority=NULL,public_revision=$3 WHERE bucket_id=$1 AND id<>$2 AND desired_enabled AND read_priority=0",
				&[&bucket, &binding, &Uuid::new_v4()],
			)
			.await?;
		}
		let observe = v::boolean(&body, "observeExternal", old["observeExternal"].as_bool().unwrap_or(true))?;
		let interval = if let Some(value) = body.get("scanInterval") {
			scan_interval(value)?
		} else {
			tx.query_one("SELECT scan_interval_seconds FROM bucket_source WHERE id=$1", &[&binding])
				.await?
				.get(0)
		};
		let flip = observe != old["observeExternal"].as_bool().unwrap_or(true);
		tx.execute("UPDATE bucket_source SET observe_external=$2,read_priority=$3,scan_interval_seconds=$4,public_revision=$5,mode_epoch=mode_epoch+CASE WHEN $6 THEN 1 ELSE 0 END WHERE id=$1",&[&binding,&observe,&read,&interval,&Uuid::new_v4(),&flip]).await?;
		if flip {
			tx.execute("UPDATE repair_job j SET state='complete',blocked_reason='observation_mode_changed',lease_owner=NULL,lease_until=NULL WHERE j.observation_binding=$1 AND j.work_origin='authoritative_restore' AND j.state<>'complete' AND NOT EXISTS(SELECT 1 FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.result_revision_id=j.revision_id AND m.source_id=j.destination_source_id AND m.observation_binding=j.observation_binding AND m.observation_epoch=j.observation_epoch AND m.request_phase IN ('publish_dispatched','native_completed'))",&[&binding]).await?;
			tx.execute("UPDATE observation_checkpoint o SET mode_epoch=b.mode_epoch,baseline_epoch=NULL,phase='idle',cursor=NULL,key_cursor=NULL,version_cursor=NULL,stage='current',lease_owner=NULL,lease_until=NULL,lease_token=lease_token+1,next_run_at=clock_timestamp(),scan_id=$2,last_error=NULL FROM bucket_source b WHERE o.binding_id=$1 AND b.id=$1",&[&binding,&Uuid::new_v4()]).await?;
		}
		tx.execute("UPDATE virtual_bucket SET public_revision=$2 WHERE id=$1", &[&bucket, &Uuid::new_v4()])
			.await?;
		(200, get(&*tx, bucket, source).await?)
	};
	let operation_id = if status == 202 { Some(super::idempotency::operation(&result)?) } else { None };
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result,operation_id) VALUES($1,'ui_user',$2,$3,$4,$5,$6)",
		&[
			&Uuid::new_v4(),
			&current.user,
			&if reconcile { "source_reconcile" } else { "binding_update" },
			&vec![bucket, source],
			&if status == 202 { "accepted" } else { "success" },
			&operation_id,
		],
	)
	.await?;
	let digest = state.keyring.request_digest(state.keyring.active, &canonical)?;
	tx.execute("INSERT INTO management_idempotency(actor_id,endpoint_scope,idempotency_key,request_hash,result_ref,expires_at,digest_key_id,response,response_status) VALUES($1,$2,$3,$4,$5,clock_timestamp()+interval '24 hours',$6,$7,$8)",&[&current.user,&scope,&idem.to_string(),&digest,&source,&state.keyring.active,&result,&status]).await?;
	tx.execute("SELECT pg_notify('hydra_observer',$1)", &[&source.to_string()]).await?;
	crate::replication::config::capture(&tx, &state.keyring, "bindings", bucket, Uuid::new_v4()).await?;
	crate::state::commit(tx).await?;
	if status == 202 {
		auth::accepted(result)
	} else {
		Ok(auth::response(status as u16, result))
	}
}

pub(super) async fn check_retirement(tx: &Transaction<'_>, bucket: Uuid, source: Option<Uuid>) -> Result<()> {
	let blocker = crate::state::topology::blocker(tx, bucket, source).await?;
	let message = match blocker.as_deref() {
		None => return Ok(()),
		Some("primary") => "Сначала назначьте другой primary S3",
		Some("last_copy") => "Для актуальной или сохранённой версии нужна другая подтверждённая копия",
		_ => "Дождитесь завершения операций, восстановления и очистки по этому бакету",
	};
	Err(ApiError::new(409, "ResourceBusy").reason(message.to_owned()))
}

pub(super) async fn detach(state: &Management, headers: &HeaderMap, bucket: Uuid, source: Uuid, body: Value) -> Result<Response> {
	v::fields(&body, &[], &[])?;
	let idem = headers
		.get("idempotency-key")
		.and_then(|h| h.to_str().ok())
		.and_then(|s| Uuid::parse_str(s).ok())
		.ok_or(ApiError::new(400, "IdempotencyKeyRequired"))?;
	let scope = format!("DELETE /api/v1/buckets/{bucket}/sources/{source}");
	let canonical =
		serde_json::to_vec(&(state.installation, &scope, headers.get("if-match").and_then(|h| h.to_str().ok()), &body)).map_err(|_| ApiError::invalid())?;
	let mut client = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
	let tx = client.transaction().await?;
	super::audit::guard(&tx).await?;
	let user = auth::session(&*tx, headers).await?;
	if !user.full {
		return Err(ApiError::new(403, "Forbidden"));
	}
	auth::check_csrf(&user, headers)?;
	super::idempotency::expire(&tx, user.user, &scope, idem).await?;
	if let Some(row) = tx
		.query_opt(
			"SELECT request_hash,digest_key_id,response FROM management_idempotency WHERE actor_id=$1 AND endpoint_scope=$2 AND idempotency_key=$3",
			&[&user.user, &scope, &idem.to_string()],
		)
		.await?
	{
		if row.get::<_, Vec<u8>>(0) != state.keyring.request_digest(row.get(1), &canonical)? {
			return Err(ApiError::new(409, "IdempotencyConflict"));
		}
		return auth::accepted(row.get(2));
	}
	tx.query_opt("SELECT id FROM virtual_bucket WHERE id=$1 AND NOT deleted FOR UPDATE", &[&bucket])
		.await?
		.ok_or(ApiError::new(404, "NotFound"))?;
	let old = get(&*tx, bucket, source).await?;
	v::etag(headers, &old["revision"])?;
	effective_binding(&tx, bucket, source).await?;
	check_retirement(&tx, bucket, Some(source)).await?;
	crate::state::topology::disable_bindings(&tx, bucket, Some(source)).await?;
	tx.execute("UPDATE virtual_bucket SET public_revision=gen_random_uuid() WHERE id=$1", &[&bucket])
		.await?;
	let op = Uuid::new_v4();
	tx.execute(
		"INSERT INTO source_operation(id,source_id,bucket_id,kind,state,report) VALUES($1,$2,$3,'source_detach','succeeded','{\"cleanup\":\"clean\"}')",
		&[&op, &source, &bucket],
	)
	.await?;
	let result = super::sources::operation(&*tx, op).await?;
	let digest = state.keyring.request_digest(state.keyring.active, &canonical)?;
	tx.execute(
		"INSERT INTO management_idempotency(actor_id,endpoint_scope,idempotency_key,request_hash,result_ref,expires_at,digest_key_id,response,response_status)
		 VALUES($1,$2,$3,$4,$5,clock_timestamp()+interval '24 hours',$6,$7,202)",
		&[&user.user, &scope, &idem.to_string(), &digest, &op, &state.keyring.active, &result],
	)
	.await?;
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result,operation_id) VALUES($1,'ui_user',$2,'source_detach',$3,'accepted',$4)",
		&[&Uuid::new_v4(), &user.user, &vec![bucket, source], &op],
	)
	.await?;
	crate::replication::config::capture(&tx, &state.keyring, "bindings", bucket, Uuid::new_v4()).await?;
	if let Some(context) = state.peer_context {
		crate::replication::capture::catalog(&tx, context, bucket).await?;
	}
	crate::state::commit(tx).await?;
	auth::accepted(result)
}
