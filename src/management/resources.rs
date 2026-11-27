use super::{ApiError, Result};
use serde_json::{Value, json};
use tokio_postgres::GenericClient;
use uuid::Uuid;
const USER: &str = "SELECT jsonb_build_object(
 'id',id,'login',normalized_login,'displayName',display_name,'role',role,'enabled',state='active','revision',public_revision,
 'createdAt',to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'))
 FROM ui_user WHERE id=ANY($1) AND NOT deleted ORDER BY id";
const PRINCIPAL: &str = "SELECT jsonb_build_object(
 'id',p.id,'name',p.label,'enabled',p.state='active','revision',p.public_revision,
 'createdAt',to_char(p.created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),
 'grants',COALESCE((SELECT jsonb_agg(CASE WHEN g.mode='simple'
   THEN jsonb_build_object('bucketId',g.bucket_id,'mode',g.mode,'access',g.simple_access)
   ELSE jsonb_build_object('bucketId',g.bucket_id,'mode',g.mode,'operations',g.operations)
   END ORDER BY g.bucket_id) FROM bucket_grant g WHERE g.principal_id=p.id),'[]'::jsonb))
 FROM s3_principal p WHERE p.id=ANY($1) AND NOT p.deleted ORDER BY p.id";
const KEY: &str = "SELECT jsonb_build_object(
 'id',k.id,'principalId',b.principal_id,'name',k.label,'accessKeyId',k.access_key_id,
 'state',CASE WHEN k.revoked_at IS NULL THEN 'active' ELSE 'revoked' END,'revision',k.public_revision,
 'expiresAt',to_char(k.expires_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),
 'createdAt',to_char(k.created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'),
 'grants',COALESCE((SELECT jsonb_agg(CASE WHEN g.mode='simple'
   THEN jsonb_build_object('bucketId',g.bucket_id,'mode',g.mode,'access',g.simple_access)
   ELSE jsonb_build_object('bucketId',g.bucket_id,'mode',g.mode,'operations',g.operations)
   END ORDER BY g.bucket_id) FROM key_grant g WHERE g.key_material_id=k.id),'[]'::jsonb))
 || CASE WHEN k.revoked_at IS NULL THEN '{}'::jsonb ELSE
  jsonb_build_object('revokedAt',to_char(k.revoked_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')) END
 FROM key_material k JOIN client_key_binding b ON b.key_material_id=k.id WHERE k.id=ANY($1) AND k.kind='own' ORDER BY k.id";
const CREDENTIAL: &str = "SELECT jsonb_build_object(
 'id',b.profile_id,'name',b.label,'revision',b.public_revision,'generation',b.generation::text,
 'appliedGeneration',b.applied_generation::text,'applyState',b.apply_state,
 'clientPrincipalId',(SELECT principal_id FROM client_key_binding WHERE key_material_id=b.key_material_id AND enabled),
 'sourceIds',COALESCE((SELECT jsonb_agg(s.id ORDER BY s.id) FROM (
  SELECT id FROM source_connection WHERE credential_id=b.profile_id AND NOT deleted ORDER BY id LIMIT 1000) s),'[]'::jsonb),
 'createdAt',to_char(b.created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'))
 FROM backend_credential b WHERE b.profile_id=ANY($1) AND NOT b.deleted ORDER BY b.profile_id";

pub async fn get<C: GenericClient + Sync>(client: &C, kind: &str, id: Uuid) -> Result<Value> {
	if kind == "uploads" {
		return super::uploads::get(client, id).await;
	}
	if kind == "operations" {
		return super::operations::get(client, id).await;
	}
	rows(client, kind, &[id]).await?.pop().ok_or(ApiError::new(404, "NotFound"))
}

pub async fn rows<C: GenericClient + Sync>(client: &C, kind: &str, ids: &[Uuid]) -> Result<Vec<Value>> {
	let sql = match kind {
		"users" => USER,
		"principals" => PRINCIPAL,
		"keys" => KEY,
		"credentials" => CREDENTIAL,
		"sources" => return super::read_model::sources(client, ids).await,
		"buckets" => return super::read_model::buckets(client, ids).await,
		_ => return Err(ApiError::new(404, "NotFound")),
	};
	Ok(client.query(sql, &[&ids]).await?.iter().map(|r| r.get(0)).collect())
}
pub async fn get_grants<C: GenericClient + Sync>(client: &C, kind: &str, id: Uuid) -> Result<Value> {
	let (table, key) = if kind == "principals" {
		("bucket_grant", "principal_id")
	} else {
		("key_grant", "key_material_id")
	};
	let rows = client
		.query(
			&format!("SELECT bucket_id,mode,simple_access,operations FROM {table} WHERE {key}=$1 ORDER BY bucket_id"),
			&[&id],
		)
		.await?;
	Ok(Value::Array(
		rows.iter()
			.map(|r| {
				if r.get::<_, String>(1) == "simple" {
					json!({"bucketId":r.get::<_,Uuid>(0),"mode":"simple","access":r.get::<_,String>(2)})
				} else {
					json!({"bucketId":r.get::<_,Uuid>(0),"mode":"advanced","operations":r.get::<_,Vec<String>>(3)})
				}
			})
			.collect(),
	))
}
pub async fn set_grants(tx: &tokio_postgres::Transaction<'_>, kind: &str, id: Uuid, value: &Value) -> Result<()> {
	super::validation::grants(value, 0)?;
	let (table, key) = if kind == "principals" {
		("bucket_grant", "principal_id")
	} else {
		("key_grant", "key_material_id")
	};
	tx.execute(&format!("DELETE FROM {table} WHERE {key}=$1"), &[&id]).await?;
	for grant in value.as_array().ok_or(ApiError::invalid())? {
		let bucket = super::validation::id(grant, "bucketId")?;
		if !tx
			.query_one("SELECT EXISTS(SELECT 1 FROM virtual_bucket WHERE id=$1 AND NOT deleted)", &[&bucket])
			.await?
			.get::<_, bool>(0)
		{
			return Err(ApiError::invalid());
		}
		let operations: Vec<String> = grant["operations"]
			.as_array()
			.map(|a| a.iter().filter_map(|s| s.as_str().map(str::to_owned)).collect())
			.unwrap_or_default();
		tx.execute(
			&format!("INSERT INTO {table}({key},bucket_id,mode,simple_access,operations) VALUES($1,$2,$3,$4,$5)"),
			&[&id, &bucket, &grant["mode"].as_str(), &grant["access"].as_str(), &operations],
		)
		.await?;
	}
	Ok(())
}
pub async fn settings<C: GenericClient + Sync>(client: &C) -> Result<Value> {
	Ok(client
		.query_one(
			"SELECT jsonb_build_object('revision',public_revision,'clientAuthMode',client_auth_mode) FROM auth_settings",
			&[],
		)
		.await?
		.get(0))
}
