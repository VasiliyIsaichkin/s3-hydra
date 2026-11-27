use super::{ApiError, Management, Result, auth, resources, validation as v};
use crate::state::capabilities::{Admission, BucketGuard};
use axum::{http::HeaderMap, response::Response};
use serde_json::{Value, json};
use uuid::Uuid;
pub async fn attach(state: &Management, headers: &HeaderMap, bucket: Uuid, body: Value) -> Result<Response> {
	v::fields(&body, &["sourceId", "observeExternal", "readPriority", "scanInterval"], &["sourceId"])?;
	let source = v::id(&body, "sourceId")?;
	let idem = headers
		.get("idempotency-key")
		.and_then(|h| h.to_str().ok())
		.and_then(|s| Uuid::parse_str(s).ok())
		.ok_or(ApiError::invalid())?;
	let mut c = state.pool.get().await.map_err(|_| ApiError::unavailable())?;
	let tx = c.transaction().await?;
	super::audit::guard(&tx).await?;
	let current = auth::session(&*tx, headers).await?;
	if !current.full {
		return Err(ApiError::new(403, "Forbidden"));
	}
	auth::origin(state, headers)?;
	auth::check_csrf(&current, headers)?;
	let scope = format!("POST /api/v1/buckets/{bucket}/sources");
	super::idempotency::expire(&tx, current.user, &scope, idem).await?;
	let canonical =
		serde_json::to_vec(&(state.installation, &scope, headers.get("if-match").and_then(|h| h.to_str().ok()), &body)).map_err(|_| ApiError::invalid())?;
	if let Some(row) = tx
		.query_opt(
			"SELECT request_hash,digest_key_id,response FROM management_idempotency WHERE actor_id=$1 AND endpoint_scope=$2 AND idempotency_key=$3",
			&[&current.user, &scope, &idem.to_string()],
		)
		.await?
	{
		if row.get::<_, Vec<u8>>(0) != state.keyring.request_digest(row.get(1), &canonical)? {
			return Err(ApiError::new(409, "IdempotencyConflict"));
		}
		return auth::accepted(row.get(2));
	}
	let armed: bool = tx
		.query_one("SELECT EXISTS(SELECT 1 FROM hydra.s3_reconstruction WHERE state='inert')", &[])
		.await?
		.get(0);
	let guard = BucketGuard::for_admission(tx, bucket, armed).await.map_err(|error| match error {
		crate::state::StateError::Conflict => ApiError::new(404, "NotFound"),
		error => error.into(),
	})?;
	let tx = guard.transaction();
	if tx
		.query_one("SELECT EXISTS(SELECT 1 FROM bucket_barrier_slot WHERE bucket_id=$1)", &[&bucket])
		.await?
		.get::<_, bool>(0)
	{
		return Err(ApiError::new(409, "ResourceBusy"));
	}
	let old = resources::get(tx, "buckets", bucket).await?;
	v::etag(headers, &old["revision"])?;
	let r=tx.query_opt("SELECT s.config_generation,b.generation FROM source_connection s JOIN backend_credential b ON b.profile_id=s.credential_id WHERE s.id=$1 AND NOT s.deleted AND NOT b.deleted FOR SHARE OF s,b",&[&source]).await?.ok_or(ApiError::new(404,"NotFound"))?;
	let staging = armed && guard.reconstruction_staging().await?;
	// Basic operations must be verified for this exact current identity and generation.
	let missing=tx.query("SELECT feature,operation FROM required_capability r WHERE bucket_id=$1 AND NOT($5::boolean AND r.reason='policy') AND NOT EXISTS(SELECT 1 FROM capability_evidence e WHERE e.source_id=$2 AND e.config_generation=$3 AND e.credential_generation=$4 AND e.feature=r.feature AND e.operation=r.operation AND e.state='supported' AND e.evidence_level=ANY(r.required_evidence))",&[&bucket,&source,&r.get::<_,i64>(0),&r.get::<_,i64>(1),&staging]).await?;
	if !missing.is_empty() {
		let mut details = vec![];
		for row in missing.iter().take(256) {
			let feature: String = row.get(0);
			let operation: String = row.get(1);
			let observed=tx.query_opt("SELECT state FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND feature=$4 AND operation=$5 ORDER BY verified_at DESC LIMIT 1",&[&source,&r.get::<_,i64>(0),&r.get::<_,i64>(1),&feature,&operation]).await?.map_or("unknown".to_owned(),|e|e.get(0));
			details.push(json!({"capability":match operation.as_str(){"GetBucketVersioning"=>"versioning","CopyObject"=>"copy_object","PutObject"|"CompleteMultipartUpload"=>"conditional_write",_=>"management_dependency"},"sourceId":source,"action":operation,"reason":format!("Форма {feature}: {observed}; требование текущего бакета не подтверждено")}));
		}
		return Err(ApiError::new(409, "SourceCapabilityConflict")
			.reason("Требования бакета не подтверждены; существующие функции сохранены".into())
			.missing(details));
	}
	let basic=tx.query_one("SELECT EXISTS(SELECT 1 FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND feature='basic' AND operation='PutGetHead' AND state='supported') AND NOT EXISTS(SELECT 1 FROM probe_run WHERE source_id=$1 AND cleanup_status<>'clean')",&[&source,&r.get::<_,i64>(0),&r.get::<_,i64>(1)]).await?.get::<_,bool>(0);
	if !basic && !staging {
		return Err(ApiError::new(409, "SourceCapabilityConflict").missing(vec![json!({"capability":"management_dependency","sourceId":source,"reason":"Не подтверждены Put/Get/Head текущих generations либо осталась незавершённая очистка probes"})]));
	}
	let previous = tx
		.query_opt(
			"SELECT id,desired_enabled,applied_state FROM bucket_source WHERE bucket_id=$1 AND source_id=$2 AND NOT configuration_blocked",
			&[&bucket, &source],
		)
		.await?;
	if previous
		.as_ref()
		.is_some_and(|row| row.get::<_, bool>(1) || row.get::<_, String>(2) != "disabled")
	{
		return Err(ApiError::new(409, "SourceAlreadyBound"));
	}
	let binding = previous.map_or_else(Uuid::new_v4, |row| row.get(0));
	let admission = Admission {
		binding,
		source,
		expected_revision: guard.revision(),
		config_generation: r.get(0),
		credential_generation: r.get(1),
		event_id: Uuid::new_v4(),
	};
	let admitted = if staging {
		guard.stage_reconstruction(&admission).await
	} else {
		guard.admit(&admission).await
	};
	use crate::state::StateError;
	admitted.map_err(|error| {
		let reason = match error {
			StateError::Capability => "Требование capability больше не подтверждено",
			StateError::Conflict => "Конфликт версии или эксклюзивного подключения источника",
			StateError::Query(ref code) if code == "23505" => "Источник уже участвует в другой привязке",
			other => return other.into(),
		};
		ApiError::new(409, "SourceCapabilityConflict").missing(vec![json!({"capability":"management_dependency","sourceId":source,"reason":reason})])
	})?;
	let priority = super::bindings::priority(body.get("readPriority").unwrap_or(&Value::Null))?;
	if priority == Some(0) {
		tx.execute(
			"UPDATE bucket_source SET read_priority=NULL,public_revision=$3 WHERE bucket_id=$1 AND source_id<>$2 AND read_priority=0",
			&[&bucket, &source, &Uuid::new_v4()],
		)
		.await?;
	} else if !tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM bucket_source WHERE bucket_id=$1 AND desired_enabled AND read_priority=0)",
			&[&bucket],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(ApiError::new(409, "PrimaryRequired").reason("Первый источник требует явного readPriority=0".into()));
	}
	let interval = body
		.get("scanInterval")
		.map(super::bindings::scan_interval)
		.transpose()?
		.unwrap_or(state.observation.default_scan_interval.as_secs() as i64);
	tx.execute(
		"UPDATE bucket_source SET observe_external=$2,read_priority=$3,scan_interval_seconds=$4 WHERE id=$1",
		&[&binding, &v::boolean(&body, "observeExternal", true)?, &priority, &interval],
	)
	.await?;
	super::bindings::initialize(tx, binding).await?;
	let policy = super::policies::get(tx, bucket).await?;
	if policy["desired"]["nativeSettings"].as_object().is_some_and(|v| !v.is_empty()) {
		let revision = Uuid::parse_str(policy["revision"].as_str().ok_or(ApiError::unavailable())?).map_err(|_| ApiError::unavailable())?;
		tx.execute("INSERT INTO native_policy_application(bucket_id,source_id,desired_revision,desired,config_generation,credential_generation) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(bucket_id,source_id) DO UPDATE SET desired_revision=excluded.desired_revision,desired=excluded.desired,config_generation=excluded.config_generation,credential_generation=excluded.credential_generation,state='pending',next_attempt_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL,lease_token=native_policy_application.lease_token+1", &[&bucket,&source,&revision,&policy["desired"],&r.get::<_,i64>(0),&r.get::<_,i64>(1)]).await?;
		tx.execute("SELECT pg_notify('hydra_native_policy',$1)", &[&bucket.to_string()]).await?;
	}
	tx.execute("UPDATE virtual_bucket SET public_revision=$2 WHERE id=$1", &[&bucket, &Uuid::new_v4()])
		.await?;
	let op = Uuid::new_v4();
	tx.execute(
		"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_attach','running')",
		&[&op, &source, &bucket],
	)
	.await?;
	let result = super::sources::operation(tx, op).await?;
	let hash = state.keyring.request_digest(state.keyring.active, &canonical)?;
	tx.execute("INSERT INTO management_idempotency(actor_id,endpoint_scope,idempotency_key,request_hash,result_ref,expires_at,digest_key_id,response,response_status) VALUES($1,$2,$3,$4,$5,now()+interval '24 hours',$6,$7,202)",&[&current.user,&scope,&idem.to_string(),&hash,&op,&state.keyring.active,&result]).await?;
	tx.execute(
		"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result,operation_id) VALUES($1,'ui_user',$2,'source_attach',$3,'accepted',$4)",
		&[&Uuid::new_v4(), &current.user, &vec![bucket, source], &op],
	)
	.await?;
	crate::replication::config::capture(tx, &state.keyring, "bindings", bucket, Uuid::new_v4()).await?;
	guard.commit().await?;
	auth::accepted(result)
}
