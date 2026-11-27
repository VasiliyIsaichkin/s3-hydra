use super::{ApiError, Result, validation as v};
use serde_json::{Value, json};
use tokio_postgres::{GenericClient, Transaction};
use uuid::Uuid;
pub async fn operation<C: GenericClient + Sync>(c: &C, id: Uuid) -> Result<Value> {
	super::operations::get(c, id).await
}
pub async fn get<C: GenericClient + Sync>(c: &C, kind: &str, id: Uuid) -> Result<Value> {
	super::read_model::get(c, kind, id).await
}
pub async fn change(
	state: &super::Management,
	tx: &Transaction<'_>,
	kind: &str,
	method: &str,
	id: Uuid,
	body: &Value,
	old: Option<&Value>,
) -> Result<(u16, Value)> {
	if kind == "buckets" {
		if method == "PATCH" || method == "DELETE" {
			return change_bucket(tx, method, id, body, old.ok_or(ApiError::invalid())?).await;
		}
		v::fields(body, &["name", "displayName", "policy"], &["name", "displayName", "policy"])?;
		let name = v::string(body, "name", 3, 63)?;
		if !name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
			|| name.starts_with(['-', '.'])
			|| name.ends_with(['-', '.'])
			|| name.contains("..")
			|| name.parse::<std::net::IpAddr>().is_ok()
		{
			return Err(ApiError::invalid());
		}
		if tx
			.query_one("SELECT EXISTS(SELECT 1 FROM virtual_bucket WHERE client_name=$1 AND NOT deleted)", &[&name])
			.await?
			.get::<_, bool>(0)
		{
			return Err(ApiError::new(409, "BucketNameConflict").reason("Это имя логического бакета уже занято".into()));
		}
		let policy = &body["policy"];
		v::fields(
			policy,
			&["conflictMode", "versioningMode", "importExistingVersions", "partitionBackground"],
			&["conflictMode"],
		)?;
		let conflict = v::string(policy, "conflictMode", 1, 30)?;
		if !["primary_site", "time_order"].contains(&conflict) {
			return Err(ApiError::invalid());
		}
		let version = policy.get("versioningMode").and_then(Value::as_str).unwrap_or("disabled");
		if !["disabled", "enabled"].contains(&version) {
			return Err(ApiError::invalid());
		}
		tx.execute(
			"INSERT INTO virtual_bucket(id,client_name,display_name) VALUES($1,$2,$3)",
			&[&id, &name, &v::string(body, "displayName", 1, 200)?],
		)
		.await?;
		tx.execute(
			"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode,import_existing_versions) VALUES($1,$2,$3,$4)",
			&[
				&id,
				&conflict,
				&if version == "enabled" { "on" } else { "off" },
				&v::boolean(policy, "importExistingVersions", false)?,
			],
		)
		.await?;
		tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,$2,'GetBucketVersioning',ARRAY['configuration_read'],'policy',0)",&[&id,&if version=="enabled"{"versioning_enabled"}else{"versioning_disabled"}]).await?;
		let partition = policy
			.get("partitionBackground")
			.map_or(Some(state.default_partition_background.as_str()), Value::as_str)
			.ok_or(ApiError::invalid())?;
		if !matches!(partition, "defer" | "local_primary") {
			return Err(ApiError::invalid());
		}
		tx.execute("UPDATE bucket_policy SET partition_background=$2 WHERE bucket_id=$1", &[&id, &partition])
			.await?;
		tx.execute(
			"UPDATE bucket_policy SET native_audit_interval_seconds=$2 WHERE bucket_id=$1",
			&[&id, &(state.observation.default_native_audit_interval.as_secs() as i64)],
		)
		.await?;
		return Ok((201, get(tx, kind, id).await?));
	}
	if !["POST", "PATCH"].contains(&method) {
		return Err(ApiError::new(404, "NotFound"));
	}
	v::fields(
		body,
		&["name", "endpoint", "bucketName", "region", "addressingStyle", "credentialId", "verifyTls"],
		if old.is_none() {
			&["name", "endpoint", "bucketName", "region", "addressingStyle", "credentialId"]
		} else {
			&[]
		},
	)?;
	if body.as_object().is_none_or(|o| o.is_empty()) || !v::boolean(body, "verifyTls", true)? {
		return Err(ApiError::invalid());
	}
	let mut desired = old.cloned().unwrap_or(json!({}));
	for (k, val) in body.as_object().ok_or(ApiError::invalid())? {
		desired[k] = val.clone();
	}
	let endpoint = v::string(&desired, "endpoint", 1, 2048)?;
	let url = url::Url::parse(endpoint).map_err(|_| ApiError::invalid())?;
	if url.scheme() != "https"
		|| url.host_str().is_none()
		|| !url.username().is_empty()
		|| url.password().is_some()
		|| url.query().is_some()
		|| url.fragment().is_some()
		|| url.path() != "/"
	{
		return Err(ApiError::invalid());
	}
	let bucket = v::string(&desired, "bucketName", 1, 255)?;
	let region = v::string(&desired, "region", 1, 128)?;
	let style = v::string(&desired, "addressingStyle", 1, 20)?;
	if !["path", "virtual_hosted"].contains(&style) {
		return Err(ApiError::invalid());
	}
	let style = if style == "virtual_hosted" { "virtual_host" } else { style };
	let credential = if body.get("credentialId").is_some() {
		v::id(body, "credentialId")?
	} else {
		tx.query_one("SELECT credential_id FROM source_connection WHERE id=$1 FOR UPDATE", &[&id])
			.await?
			.get(0)
	};
	if !tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM backend_credential WHERE profile_id=$1 AND NOT deleted)",
			&[&credential],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(ApiError::invalid());
	}
	let origin = crate::sources::https_origin(&url).ok_or(ApiError::invalid())?;
	if let Some(old) = old {
		let original_credential: Uuid = tx
			.query_one("SELECT credential_id FROM source_connection WHERE id=$1 FOR UPDATE", &[&id])
			.await?
			.get(0);
		if credential != original_credential
			&& tx
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM multipart_source WHERE source_id=$1 AND state NOT IN ('aborted','rejected','completed'))",
					&[&id],
				)
				.await?
				.get::<_, bool>(0)
		{
			return Err(ApiError::new(409, "ResourceBusy")
				.reason("Сначала завершите multipart и его очистку; ротация ключа внутри прежнего профиля остаётся доступной".into()));
		}
		if tx.query_one("SELECT EXISTS(SELECT 1 FROM probe_run WHERE source_id=$1 AND cleanup_status<>'clean') OR EXISTS(SELECT 1 FROM source_operation WHERE source_id=$1 AND state='running' AND kind<>'source_attach')",&[&id]).await?.get::<_,bool>(0) {
            return Err(ApiError::new(409,"ResourceBusy").reason("Сначала завершите диагностику и очистку: поколения конфигурации и доступа нужны для восстановления".into()));
        }
		if (old["endpoint"]!=endpoint || old["bucketName"]!=bucket) && tx.query_one("SELECT EXISTS(SELECT 1 FROM bucket_source WHERE source_id=$1) OR EXISTS(SELECT 1 FROM replica_state WHERE source_id=$1) OR EXISTS(SELECT 1 FROM probe_run WHERE source_id=$1) OR EXISTS(SELECT 1 FROM multipart_source WHERE source_id=$1) OR EXISTS(SELECT 1 FROM repair_job WHERE destination_source_id=$1)",&[&id]).await?.get::<_,bool>(0) {return Err(ApiError::new(409,"ResourceBusy"));}
		tx.execute("UPDATE source_connection SET label=$2,endpoint=$3,normalized_endpoint=$4,bucket_name=$5,region=$6,addressing_style=$7,credential_id=$8,config_generation=config_generation+1,public_revision=$9 WHERE id=$1",&[&id,&v::string(&desired,"name",1,200)?,&endpoint,&origin,&bucket,&region,&style,&credential,&Uuid::new_v4()]).await?;
	} else {
		tx.execute(
			"INSERT INTO source_connection(id,label,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8)",
			&[
				&id,
				&v::string(&desired, "name", 1, 200)?,
				&endpoint,
				&origin,
				&bucket,
				&region,
				&style,
				&credential,
			],
		)
		.await?;
	}
	let operation_id = Uuid::new_v4();
	tx.execute(
		"INSERT INTO source_operation(id,source_id,kind,state) VALUES($1,$2,$3,'running')",
		&[&operation_id, &id, &if old.is_none() { "source_create" } else { "source_update" }],
	)
	.await?;
	Ok((202, operation(tx, operation_id).await?))
}

async fn change_bucket(tx: &Transaction<'_>, method: &str, bucket: Uuid, body: &Value, old: &Value) -> Result<(u16, Value)> {
	let revision: Uuid = tx
		.query_opt("SELECT public_revision FROM virtual_bucket WHERE id=$1 AND NOT deleted FOR UPDATE", &[&bucket])
		.await?
		.ok_or(ApiError::new(404, "NotFound"))?
		.get(0);
	if old["revision"] != revision.to_string() {
		return Err(ApiError::new(412, "StaleRevision"));
	}
	if method == "PATCH" {
		v::fields(body, &["displayName"], &["displayName"])?;
		let name = v::string(body, "displayName", 1, 200)?;
		tx.execute(
			"UPDATE virtual_bucket SET display_name=$2,public_revision=gen_random_uuid() WHERE id=$1",
			&[&bucket, &name],
		)
		.await?;
		return Ok((200, get(tx, "buckets", bucket).await?));
	}
	v::fields(body, &[], &[])?;
	super::bindings::check_retirement(tx, bucket, None).await?;
	crate::state::topology::disable_bindings(tx, bucket, None).await?;
	tx.execute(
		"UPDATE virtual_bucket SET deleted=true,state='deleted',public_revision=gen_random_uuid() WHERE id=$1",
		&[&bucket],
	)
	.await?;
	Ok((204, Value::Null))
}
