//! Native policy facts are read-only projections on P11 standby, not executable jobs.
use crate::state::{Result, StateError};
use serde::Deserialize;
use serde_json::Value;
use tokio_postgres::Transaction;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
	#[serde(default)]
	config_identity: Vec<u8>,
	#[serde(default)]
	credential_identity: Vec<u8>,
	desired_revision: Uuid,
	applied_revision: Option<Uuid>,
	desired: Value,
	actual: Option<Value>,
	state: String,
	request_phase: String,
	last_error: Option<String>,
	config_generation: String,
	credential_generation: String,
	applied_at_us: Option<String>,
	actual_checked_at_us: Option<String>,
}
fn number(value: &str) -> Result<i64> {
	value.parse().ok().filter(|v| *v >= 0).ok_or(StateError::Peer("NATIVE_POLICY_COUNTER"))
}
pub async fn capture(tx: &Transaction<'_>, bucket: Uuid, source: Uuid) -> Result<Vec<u8>> {
	let row=tx.query_opt("SELECT jsonb_build_object('desired_revision',desired_revision,'applied_revision',applied_revision,'desired',desired,'actual',actual,'state',state,'request_phase',request_phase,'last_error',last_error,'config_generation',config_generation::text,'credential_generation',credential_generation::text,'applied_at_us',((extract(epoch FROM applied_at)*1000000)::bigint)::text,'actual_checked_at_us',((extract(epoch FROM actual_checked_at)*1000000)::bigint)::text) FROM native_policy_application WHERE bucket_id=$1 AND source_id=$2",&[&bucket,&source]).await?;
	let Some(row) = row else { return Ok(Vec::new()) };
	let mut value: Value = row.get(0);
	if let Ok(identity) = super::source_identity::state(tx, source).await
		&& value["config_generation"].as_str().and_then(|v| v.parse::<i64>().ok()) == Some(identity.config_generation)
		&& value["credential_generation"].as_str().and_then(|v| v.parse::<i64>().ok()) == Some(identity.credential_generation)
	{
		value["config_identity"] = serde_json::json!(identity.config_identity);
		value["credential_identity"] = serde_json::json!(identity.credential_identity);
	}
	serde_json::to_vec(&value).map_err(|_| StateError::Configuration)
}
pub async fn apply(tx: &Transaction<'_>, bucket: Uuid, source: Uuid, bytes: &[u8]) -> Result<()> {
	if bytes.is_empty() {
		return Ok(());
	}
	let p: Policy = serde_json::from_slice(bytes).map_err(|_| StateError::Peer("NATIVE_POLICY_FORMAT"))?;
	if !matches!(p.state.as_str(), "pending" | "applied" | "partial" | "blocked")
		|| !matches!(p.request_phase.as_str(), "unused" | "dispatched" | "readback" | "complete" | "unknown")
		|| p.last_error.as_ref().is_some_and(|v| v.len() > 256)
		|| !super::config_schema::bounded_json(&p.desired, 8192)
		|| p.actual.as_ref().is_some_and(|v| !super::config_schema::bounded_json(v, 8192))
	{
		return Err(StateError::Peer("NATIVE_POLICY_STATE"));
	}
	let config = number(&p.config_generation)?;
	let credential = number(&p.credential_generation)?;
	let Some((config, credential)) =
		super::source_identity::generations(tx, source, config as u64, credential as u64, &p.config_identity, &p.credential_identity).await?
	else {
		return Ok(());
	};
	let applied = p.applied_at_us.as_deref().map(number).transpose()?;
	let checked = p.actual_checked_at_us.as_deref().map(number).transpose()?;
	let row=tx.query_opt("SELECT v.policy_revision,s.config_generation::bigint,c.generation::bigint FROM virtual_bucket v JOIN bucket_source b ON b.bucket_id=v.id JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE v.id=$1 AND s.id=$2",&[&bucket,&source]).await?.ok_or(StateError::Peer("PENDING_POLICY_CONFIGURATION"))?;
	if row.get::<_, Uuid>(0) != p.desired_revision || row.get::<_, i64>(1) > config || row.get::<_, i64>(2) > credential {
		return Ok(());
	}
	if row.get::<_, i64>(1) != config || row.get::<_, i64>(2) != credential {
		return Err(StateError::Peer("PENDING_POLICY_GENERATIONS"));
	}
	tx.execute("INSERT INTO native_policy_application(bucket_id,source_id,desired_revision,applied_revision,desired,actual,state,request_phase,last_error,config_generation,credential_generation,applied_at,actual_checked_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,to_timestamp(($12::bigint/1000000)::double precision)+($12::bigint%1000000)*interval '1 microsecond',to_timestamp(($13::bigint/1000000)::double precision)+($13::bigint%1000000)*interval '1 microsecond') ON CONFLICT(bucket_id,source_id) DO UPDATE SET desired_revision=excluded.desired_revision,applied_revision=excluded.applied_revision,desired=excluded.desired,actual=excluded.actual,state=excluded.state,request_phase=excluded.request_phase,last_error=excluded.last_error,config_generation=excluded.config_generation,credential_generation=excluded.credential_generation,applied_at=excluded.applied_at,actual_checked_at=excluded.actual_checked_at",&[&bucket,&source,&p.desired_revision,&p.applied_revision,&p.desired,&p.actual,&p.state,&p.request_phase,&p.last_error,&config,&credential,&applied,&checked]).await?;
	Ok(())
}

/// Received desired settings become local jobs; the roster barrier still gates IO.
pub async fn schedule(tx: &Transaction<'_>, bucket: Uuid) -> Result<()> {
	let row=tx.query_one("SELECT v.policy_revision,jsonb_build_object('conflictMode',p.conflict_mode,'versioningMode',CASE WHEN p.versioning_mode='on' THEN 'enabled' ELSE 'disabled' END,'importExistingVersions',p.import_existing_versions,'nativeSettings',p.native_settings,'nativeAuditInterval',p.native_audit_interval_seconds::text||'s','partitionBackground',p.partition_background) FROM virtual_bucket v JOIN bucket_policy p ON p.bucket_id=v.id WHERE v.id=$1",&[&bucket]).await?;
	let revision: Uuid = row.get(0);
	let desired: Value = row.get(1);
	tx.execute("INSERT INTO native_policy_application(bucket_id,source_id,desired_revision,desired,config_generation,credential_generation) SELECT b.bucket_id,b.source_id,$2,$3,s.config_generation,c.generation FROM bucket_source b JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE b.bucket_id=$1 AND b.desired_enabled AND NOT b.configuration_blocked ON CONFLICT(bucket_id,source_id) DO UPDATE SET desired_revision=excluded.desired_revision,desired=excluded.desired,config_generation=excluded.config_generation,credential_generation=excluded.credential_generation,state=CASE WHEN native_policy_application.state='applied' AND native_policy_application.desired->'versioningMode'=excluded.desired->'versioningMode' AND native_policy_application.desired->'nativeSettings'=excluded.desired->'nativeSettings' THEN 'applied' ELSE 'pending' END,applied_revision=CASE WHEN native_policy_application.state='applied' AND native_policy_application.desired->'versioningMode'=excluded.desired->'versioningMode' AND native_policy_application.desired->'nativeSettings'=excluded.desired->'nativeSettings' THEN excluded.desired_revision ELSE native_policy_application.applied_revision END,lease_owner=NULL,lease_until=NULL,lease_token=native_policy_application.lease_token+1,next_attempt_at=clock_timestamp() WHERE native_policy_application.desired_revision<>excluded.desired_revision",&[&bucket,&revision,&desired]).await?;
	Ok(())
}
