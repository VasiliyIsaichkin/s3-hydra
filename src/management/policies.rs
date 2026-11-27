use super::{ApiError, Management, Result, validation as v};
use serde_json::{Value, json};
use tokio_postgres::{GenericClient, Transaction};
use uuid::Uuid;

pub async fn get<C: GenericClient + Sync>(tx: &C, bucket: Uuid) -> Result<Value> {
	let row=tx.query_opt("SELECT v.policy_revision,p.conflict_mode,p.versioning_mode,p.import_existing_versions,p.native_settings,p.native_audit_interval_seconds FROM virtual_bucket v JOIN bucket_policy p ON p.bucket_id=v.id WHERE v.id=$1 AND NOT v.deleted",&[&bucket]).await?.ok_or(ApiError::new(404,"NotFound"))?;
	let revision: Uuid = row.get(0);
	let settings: Value = row.get(4);
	let mut native = json!({});
	for field in ["cors", "lifecycle", "objectLock"] {
		if let Some(value) = settings.get(field) {
			native[field] = value.clone();
		}
	}
	let mut desired = json!({"conflictMode":row.get::<_,String>(1),"versioningMode":if row.get::<_,String>(2)=="on"{"enabled"}else{"disabled"},"importExistingVersions":row.get::<_,bool>(3),"nativeSettings":native,"nativeAuditInterval":format!("{}s",row.get::<_,i64>(5))});
	desired["partitionBackground"] = json!(
		tx.query_one("SELECT partition_background FROM bucket_policy WHERE bucket_id=$1", &[&bucket])
			.await?
			.get::<_, String>(0)
	);
	// Keep one canonical configuration shape for defaults and applied updates.
	if desired["nativeSettings"].is_null() {
		desired["nativeSettings"] = json!({});
	}
	let applications=tx.query("SELECT a.source_id,CASE WHEN a.config_generation<>s.config_generation OR a.credential_generation<>c.generation THEN 'blocked' ELSE a.state END,a.applied_revision,to_char(a.applied_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),CASE WHEN a.config_generation<>s.config_generation OR a.credential_generation<>c.generation THEN 'SourceGenerationChanged' ELSE a.last_error END,a.actual,a.operation_id,to_char(a.actual_checked_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') FROM native_policy_application a JOIN bucket_source b ON b.bucket_id=a.bucket_id AND b.source_id=a.source_id JOIN source_connection s ON s.id=a.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE a.bucket_id=$1 AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted ORDER BY a.source_id LIMIT 1000",&[&bucket]).await?;
	let mut sources = Vec::new();
	let mut complete = 0;
	let mut blocked = 0;
	for a in &applications {
		let state: String = a.get(1);
		if state == "applied" {
			complete += 1;
		}
		if state == "blocked" {
			blocked += 1;
		}
		let mut value = json!({"sourceId":a.get::<_,Uuid>(0),"state":state});
		if let Some(rev) = a.get::<_, Option<Uuid>>(2) {
			value["appliedRevision"] = json!(rev);
		}
		if let Some(time) = a.get::<_, Option<String>>(3) {
			value["appliedAt"] = json!(time);
		}
		if let Some(reason) = a.get::<_, Option<String>>(4) {
			value["reason"] = json!(reason);
		}
		if let Some(actual) = a.get::<_, Option<Value>>(5) {
			value["actual"] = actual;
		}
		if let Some(time) = a.get::<_, Option<String>>(7) {
			value["actualCheckedAt"] = json!(time);
		}
		sources.push(value);
	}
	let state = if applications.is_empty() || complete == applications.len() {
		"applied"
	} else if complete > 0 {
		"partial"
	} else if blocked == applications.len() {
		"blocked"
	} else {
		"pending"
	};
	let mut result = json!({"bucketId":bucket,"revision":revision,"desired":desired,"applyState":state,"appliedSources":sources});
	if let Some(id) = applications.iter().find_map(|a| a.get::<_, Option<Uuid>>(6)) {
		result["operationId"] = json!(id);
	}
	Ok(result)
}

pub async fn change(state: &Management, tx: &Transaction<'_>, bucket: Uuid, body: &Value, old: &Value) -> Result<(u16, Value)> {
	v::fields(
		body,
		&[
			"conflictMode",
			"versioningMode",
			"importExistingVersions",
			"nativeSettings",
			"nativeAuditInterval",
			"partitionBackground",
		],
		&[],
	)?;
	if body.as_object().is_none_or(|v| v.is_empty()) {
		return Err(ApiError::invalid());
	}
	tx.query_one("SELECT id FROM virtual_bucket WHERE id=$1 AND NOT deleted FOR UPDATE", &[&bucket])
		.await?;
	if tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM native_policy_attempt WHERE bucket_id=$1 AND state IN ('dispatched','unknown'))",
			&[&bucket],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(ApiError::new(409, "ResourceBusy").reason("Предыдущий исход native-настройки не установлен; повтор записи запрещён".into()));
	}
	let mut desired = old["desired"].clone();
	for field in ["conflictMode", "versioningMode", "importExistingVersions", "partitionBackground"] {
		if let Some(value) = body.get(field) {
			desired[field] = value.clone();
		}
	}
	let conflict = v::string(&desired, "conflictMode", 1, 30)?.to_owned();
	if !["primary_site", "time_order"].contains(&conflict.as_str()) {
		return Err(ApiError::invalid());
	}
	let version = v::string(&desired, "versioningMode", 1, 30)?.to_owned();
	if !["disabled", "enabled"].contains(&version.as_str()) {
		return Err(ApiError::invalid());
	}
	let history = v::boolean(&desired, "importExistingVersions", false)?;
	let partition = v::string(&desired, "partitionBackground", 1, 32)?;
	if !matches!(partition, "defer" | "local_primary") {
		return Err(ApiError::invalid());
	}
	tx.execute("UPDATE bucket_policy SET partition_background=$2 WHERE bucket_id=$1", &[&bucket, &partition])
		.await?;
	if desired["versioningMode"] != old["desired"]["versioningMode"] {
		let busy=tx.query_one("SELECT EXISTS(SELECT 1 FROM multipart_upload WHERE bucket_id=$1 AND state NOT IN ('completed','aborted')) OR EXISTS(SELECT 1 FROM operation WHERE bucket_id=$1 AND state IN ('prepared','indeterminate')) OR EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND m.request_phase IN ('publish_armed','publish_dispatched','native_completed','create_dispatched','staging')) OR EXISTS(SELECT 1 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND j.state<>'complete')",&[&bucket]).await?.get::<_,bool>(0);
		if busy {
			return Err(ApiError::new(409, "ResourceBusy"));
		}
		tx.execute("UPDATE observation_checkpoint o SET phase='idle',stage='current',cursor=NULL,version_cursor=NULL,key_cursor=NULL,candidate_cursor=NULL,candidate_mtime=NULL,baseline=baseline-'pendingPage',next_run_at=clock_timestamp(),next_scan_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL,lease_token=lease_token+1 FROM bucket_source b WHERE b.id=o.binding_id AND b.bucket_id=$1", &[&bucket]).await?;
	}
	if let Some(settings) = body.get("nativeSettings") {
		v::fields(settings, &["cors", "lifecycle", "objectLock"], &[])?;
		for (field, value) in settings.as_object().ok_or(ApiError::invalid())? {
			if value.is_null() {
				desired["nativeSettings"].as_object_mut().ok_or(ApiError::invalid())?.remove(field);
			} else {
				desired["nativeSettings"][field] = crate::sources::policies::normalize(field, value).map_err(|_| ApiError::invalid())?;
			}
		}
	}
	let interval = if let Some(value) = body.get("nativeAuditInterval") {
		super::bindings::scan_interval(value)?
	} else {
		super::bindings::scan_interval(&desired["nativeAuditInterval"])?
	};
	desired["nativeAuditInterval"] = json!(format!("{interval}s"));
	let native_changed = desired["versioningMode"] != old["desired"]["versioningMode"] || desired["nativeSettings"] != old["desired"]["nativeSettings"];
	let rows=tx.query("SELECT b.source_id,s.config_generation,c.generation FROM bucket_source b JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE b.bucket_id=$1 AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted FOR SHARE OF b,s,c",&[&bucket]).await?;
	for row in rows.iter().filter(|_| native_changed) {
		for field in desired["nativeSettings"]
			.as_object()
			.ok_or(ApiError::invalid())?
			.keys()
			.map(String::as_str)
			.chain(std::iter::once("versioningMode"))
		{
			let operation = crate::sources::policies::read_operation(field);
			let supported=tx.query_one("SELECT EXISTS(SELECT 1 FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND operation=$4 AND feature='native_policy' AND evidence_level='configuration_read' AND state='supported')",&[&row.get::<_,Uuid>(0),&row.get::<_,i64>(1),&row.get::<_,i64>(2),&operation]).await?.get::<_,bool>(0);
			if !supported {
				return Err(ApiError::new(409, "SourceCapabilityConflict").reason(format!(
					"Источник {}: {operation} не подтверждён для текущих credentials",
					row.get::<_, Uuid>(0)
				)));
			}
			let value = if field == "versioningMode" {
				&desired[field]
			} else {
				&desired["nativeSettings"][field]
			};
			let write = crate::sources::policies::write_operation(field, value);
			if tx.query_one("SELECT EXISTS(SELECT 1 FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND operation=$4 AND feature='native_policy' AND evidence_level='configuration_write' AND state='unsupported')",&[&row.get::<_,Uuid>(0),&row.get::<_,i64>(1),&row.get::<_,i64>(2),&write]).await?.get::<_,bool>(0) {
				return Err(ApiError::new(409,"SourceCapabilityConflict").reason(format!("Источник {}: {write} не поддерживается в проверенной форме",row.get::<_,Uuid>(0))));
			}
		}
	}
	let revision = Uuid::new_v4();
	let operation = Uuid::new_v4();
	tx.execute(
		"DELETE FROM required_capability WHERE bucket_id=$1 AND reason='policy' AND feature IN ('versioning_enabled','versioning_disabled','native_policy')",
		&[&bucket],
	)
	.await?;
	tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,$2,'GetBucketVersioning',ARRAY['configuration_read'],'policy',0)", &[&bucket,&if version=="enabled" {"versioning_enabled"}else{"versioning_disabled"}]).await?;
	for (field, value) in desired["nativeSettings"].as_object().ok_or(ApiError::invalid())? {
		for (operation, level) in [
			(crate::sources::policies::read_operation(field), "configuration_read"),
			(crate::sources::policies::write_operation(field, value), "configuration_write"),
		] {
			tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,'native_policy',$2,ARRAY[$3::text],'policy',0) ON CONFLICT(bucket_id,feature,operation,reason) DO NOTHING", &[&bucket,&operation,&level]).await?;
		}
	}
	tx.execute("UPDATE bucket_policy SET conflict_mode=$2,versioning_mode=$3,import_existing_versions=$4,native_settings=$5,native_audit_interval_seconds=$6 WHERE bucket_id=$1",&[&bucket,&conflict,&if version=="enabled"{"on"}else{"off"},&history,&desired["nativeSettings"],&interval]).await?;
	tx.execute(
		"UPDATE virtual_bucket SET policy_revision=$2,public_revision=$3,desired_revision=desired_revision+1 WHERE id=$1",
		&[&bucket, &revision, &Uuid::new_v4()],
	)
	.await?;
	tx.execute(
		"INSERT INTO source_operation(id,bucket_id,kind,state) VALUES($1,$2,'bucket_policy_apply','running')",
		&[&operation, &bucket],
	)
	.await?;
	if rows.is_empty() {
		tx.execute(
			"UPDATE source_operation SET state='succeeded',report='{\"cleanup\":\"clean\"}' WHERE id=$1",
			&[&operation],
		)
		.await?;
	}
	if !native_changed {
		tx.execute("UPDATE native_policy_application SET desired_revision=$2,applied_revision=CASE WHEN state='applied' THEN $2 ELSE applied_revision END,desired=$3 WHERE bucket_id=$1",&[&bucket,&revision,&desired]).await?;
		tx.execute(
			"UPDATE source_operation SET state='succeeded',report='{\"cleanup\":\"clean\"}' WHERE id=$1",
			&[&operation],
		)
		.await?;
		return Ok((202, super::sources::operation(tx, operation).await?));
	}
	// In peer mode the aggregate policy identity is finalized by config capture.
	// Close admission in the same management transaction, after that identity is known.
	for row in rows {
		tx.execute("INSERT INTO native_policy_application(bucket_id,source_id,desired_revision,desired,operation_id,config_generation,credential_generation,next_audit_at) VALUES($1,$2,$3,$4,$5,$6,$7,clock_timestamp()+$8::double precision*interval '1 second') ON CONFLICT(bucket_id,source_id) DO UPDATE SET desired_revision=excluded.desired_revision,desired=excluded.desired,operation_id=excluded.operation_id,config_generation=excluded.config_generation,credential_generation=excluded.credential_generation,state='pending',request_phase='unused',lease_owner=NULL,lease_until=NULL,lease_token=native_policy_application.lease_token+1,next_attempt_at=clock_timestamp(),last_error=NULL",&[&bucket,&row.get::<_,Uuid>(0),&revision,&desired,&operation,&row.get::<_,i64>(1),&row.get::<_,i64>(2),&(interval as f64)]).await?;
	}
	if old["operationId"].is_string() {
		tx.execute(
			"UPDATE source_operation SET state='failed',report='{\"reason\":\"superseded\"}' WHERE id=$1 AND state='running'",
			&[&Uuid::parse_str(old["operationId"].as_str().ok_or(ApiError::invalid())?).map_err(|_| ApiError::invalid())?],
		)
		.await?;
	}
	tx.execute("SELECT pg_notify('hydra_native_policy',$1)", &[&bucket.to_string()]).await?;
	let _ = state;
	Ok((202, super::sources::operation(tx, operation).await?))
}
