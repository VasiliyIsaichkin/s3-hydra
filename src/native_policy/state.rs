use crate::objects::{ObjectService, model::unavailable};
use serde_json::{Value, json};
use uuid::Uuid;

pub(super) struct Job {
	pub bucket: Uuid,
	pub source: Uuid,
	pub revision: Uuid,
	pub desired: Value,
	pub config: i64,
	pub credential: i64,
	pub token: i64,
}

async fn capture(service: &ObjectService, tx: &deadpool_postgres::Transaction<'_>, bucket: Uuid, source: Uuid, readiness: bool) -> s3s::S3Result<()> {
	if let Some(context) = service.management.peer_context {
		if readiness {
			crate::replication::capture::source(tx, context, source).await.map_err(unavailable)?;
		}
		if let Some(row) = tx
			.query_opt("SELECT id FROM bucket_source WHERE bucket_id=$1 AND source_id=$2", &[&bucket, &source])
			.await
			.map_err(unavailable)?
		{
			crate::replication::capture::binding(tx, context, row.get(0)).await.map_err(unavailable)?;
		}
	}
	Ok(())
}

pub(super) async fn claim(service: &ObjectService) -> s3s::S3Result<Option<Job>> {
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	if !tx
		.query_one(
			"SELECT NOT EXISTS(SELECT 1 FROM peer_local_state WHERE enabled AND site_id<>primary_site_id)",
			&[],
		)
		.await
		.map_err(unavailable)?
		.get::<_, bool>(0)
	{
		return Ok(None);
	}
	let row=tx.query_opt("WITH candidate AS (SELECT a.bucket_id,a.source_id FROM native_policy_application a JOIN virtual_bucket v ON v.id=a.bucket_id JOIN bucket_source b ON b.bucket_id=a.bucket_id AND b.source_id=a.source_id JOIN source_connection s ON s.id=a.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE NOT v.deleted AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted AND a.config_generation=s.config_generation AND a.credential_generation=c.generation AND a.desired_revision=v.policy_revision AND ((a.state='pending' AND a.next_attempt_at<=clock_timestamp()) OR (a.state='applied' AND a.next_audit_at<=clock_timestamp())) AND (a.lease_until IS NULL OR a.lease_until<=clock_timestamp()) ORDER BY LEAST(a.next_attempt_at,a.next_audit_at),a.bucket_id,a.source_id FOR UPDATE OF a SKIP LOCKED LIMIT 1) UPDATE native_policy_application a SET lease_owner=$1,lease_token=lease_token+1,lease_until=clock_timestamp()+interval '60 seconds',state='pending' FROM candidate c WHERE a.bucket_id=c.bucket_id AND a.source_id=c.source_id RETURNING a.bucket_id,a.source_id,a.desired_revision,a.desired,a.config_generation,a.credential_generation,a.lease_token",&[&service.instance]).await.map_err(unavailable)?;
	let job = row.map(|r| Job {
		bucket: r.get(0),
		source: r.get(1),
		revision: r.get(2),
		desired: r.get(3),
		config: r.get(4),
		credential: r.get(5),
		token: r.get(6),
	});
	if let Some(job) = &job {
		capture(service, &tx, job.bucket, job.source, false).await?;
	}
	tx.commit().await.map_err(unavailable)?;
	Ok(job)
}

pub(super) async fn delay(service: &ObjectService) -> s3s::S3Result<std::time::Duration> {
	let next:Option<f64>=service.pools.background.get().await.map_err(unavailable)?.query_one("SELECT extract(epoch FROM min(GREATEST(CASE WHEN a.state='applied' THEN a.next_audit_at ELSE a.next_attempt_at END,COALESCE(a.lease_until,'epoch'::timestamptz)))-clock_timestamp())::double precision FROM native_policy_application a JOIN virtual_bucket v ON v.id=a.bucket_id JOIN bucket_source b ON b.bucket_id=a.bucket_id AND b.source_id=a.source_id JOIN source_connection s ON s.id=a.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE a.state IN ('pending','applied') AND NOT v.deleted AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted AND a.config_generation=s.config_generation AND a.credential_generation=c.generation AND a.desired_revision=v.policy_revision", &[]).await.map_err(unavailable)?.get(0);
	let fallback = service.observation.queue_poll_interval;
	Ok(next
		.filter(|s| s.is_finite() && *s > 0.0)
		.map(std::time::Duration::from_secs_f64)
		.unwrap_or(fallback)
		.min(fallback))
}

pub(super) async fn unresolved(service: &ObjectService, job: &Job, field: &str) -> s3s::S3Result<bool> {
	Ok(service
		.pools
		.background
		.get()
		.await
		.map_err(unavailable)?
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM native_policy_attempt WHERE bucket_id=$1 AND source_id=$2 AND field=$3 AND state IN ('dispatched','unknown'))",
			&[&job.bucket, &job.source, &field],
		)
		.await
		.map_err(unavailable)?
		.get(0))
}

pub(super) async fn dispatch(service: &ObjectService, job: &Job, field: &str, value: &Value, projection: i64) -> s3s::S3Result<Uuid> {
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	crate::state::auxiliary_receipts::guard(&tx, Some(projection)).await.map_err(unavailable)?;
	service.management.recovery.check(&*tx).await.map_err(unavailable)?;
	let mut barrier = None;
	if let Some(context) = service.management.peer_context {
		tx.query_one(
			"SELECT id FROM virtual_bucket WHERE id=$1 AND policy_revision=$2 FOR UPDATE",
			&[&job.bucket, &job.revision],
		)
		.await
		.map_err(unavailable)?;
		let id = crate::replication::policy_barrier::begin(&tx, context, job.bucket, job.revision)
			.await
			.map_err(|_| s3s::s3_error!(OperationAborted))?;
		if !crate::replication::policy_barrier::can_apply(&tx, job.bucket, job.revision)
			.await
			.map_err(unavailable)?
		{
			crate::state::commit(tx).await.map_err(unavailable)?;
			return Err(s3s::s3_error!(OperationAborted));
		}
		barrier = Some(id);
	}
	if !tx
		.query_one("SELECT hydra_background_allowed($1)", &[&job.bucket])
		.await
		.map_err(unavailable)?
		.get::<_, bool>(0)
	{
		return Err(s3s::s3_error!(OperationAborted));
	}
	tx.query_opt(
		"SELECT id FROM virtual_bucket WHERE id=$1 AND policy_revision=$2 AND NOT deleted FOR SHARE",
		&[&job.bucket, &job.revision],
	)
	.await
	.map_err(unavailable)?
	.ok_or_else(|| s3s::s3_error!(OperationAborted))?;
	let valid=tx.query_opt("SELECT a.source_id FROM native_policy_application a JOIN bucket_source b ON b.bucket_id=a.bucket_id AND b.source_id=a.source_id JOIN source_connection s ON s.id=a.source_id JOIN backend_credential c ON c.profile_id=s.credential_id JOIN key_material k ON k.id=c.key_material_id WHERE a.bucket_id=$1 AND a.source_id=$2 AND a.desired_revision=$3 AND a.lease_owner=$4 AND a.lease_token=$5 AND a.lease_until>clock_timestamp() AND s.config_generation=$6 AND c.generation=$7 AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted AND NOT k.deleted AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at>clock_timestamp()) AND NOT EXISTS(SELECT 1 FROM native_policy_attempt WHERE bucket_id=$1 AND source_id=$2 AND field=$8 AND state IN ('dispatched','unknown')) FOR UPDATE OF a FOR SHARE OF b,s,c,k",&[&job.bucket,&job.source,&job.revision,&service.instance,&job.token,&job.config,&job.credential,&field]).await.map_err(unavailable)?;
	if valid.is_none() {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let id = Uuid::new_v4();
	tx.execute("INSERT INTO native_policy_attempt(id,bucket_id,source_id,desired_revision,field,desired_value,config_generation,credential_generation,state) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'dispatched')",&[&id,&job.bucket,&job.source,&job.revision,&field,&value,&job.config,&job.credential]).await.map_err(unavailable)?;
	tx.execute("UPDATE native_policy_attempt SET barrier_id=$2 WHERE id=$1", &[&id, &barrier])
		.await
		.map_err(unavailable)?;
	crate::state::auxiliary_receipts::prepare(
		&tx,
		crate::state::auxiliary_receipts::Key {
			kind: "policy",
			subject: id,
			source: job.source,
			ordinal: 0,
		},
		projection,
		&json!({"bucket":job.bucket,"revision":job.revision,"field":field,"value":value,"config":job.config,"credential":job.credential}),
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE native_policy_application SET request_phase='dispatched' WHERE bucket_id=$1 AND source_id=$2",
		&[&job.bucket, &job.source],
	)
	.await
	.map_err(unavailable)?;
	capture(service, &tx, job.bucket, job.source, false).await?;
	crate::state::commit(tx).await.map_err(unavailable)?;
	Ok(id)
}

pub(super) async fn receipt(service: &ObjectService, attempt: Uuid, state: &str, code: Option<&str>) -> s3s::S3Result<()> {
	// An exact immutable dispatch receipt survives an application lease handoff.
	let source: Uuid = service
		.pools
		.background
		.get()
		.await
		.map_err(unavailable)?
		.query_one(
			"SELECT source_id FROM hydra.native_aux_attempt WHERE kind='policy' AND subject_id=$1 AND ordinal=0",
			&[&attempt],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	crate::state::auxiliary_receipts::record(
		&service.pools.background,
		crate::state::auxiliary_receipts::Key {
			kind: "policy",
			subject: attempt,
			source,
			ordinal: 0,
		},
		&json!({"phase":state,"error":code}),
	)
	.await
	.map_err(unavailable)?;
	service
		.pools
		.background
		.get()
		.await
		.map_err(unavailable)?
		.execute(
			"UPDATE native_policy_attempt SET state=$2,outcome=$3,finished_at=clock_timestamp() WHERE id=$1 AND state IN ('dispatched','unknown')",
			&[&attempt, &state, &json!({"code":code})],
		)
		.await
		.map_err(unavailable)?;
	Ok(())
}

pub(super) async fn evidence(service: &ObjectService, job: &Job, field: &str, value: &Value, state: &str) -> s3s::S3Result<()> {
	let operation = crate::sources::policies::write_operation(field, value);
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	if tx.query_opt("SELECT s.id FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id JOIN native_policy_application a ON a.source_id=s.id AND a.bucket_id=$4 WHERE s.id=$1 AND s.config_generation=$2 AND c.generation=$3 AND a.desired_revision=$5 AND a.lease_owner=$6 AND a.lease_token=$7 AND a.lease_until>clock_timestamp() AND NOT s.deleted AND NOT c.deleted FOR UPDATE OF s FOR SHARE OF a,c",&[&job.source,&job.config,&job.credential,&job.bucket,&job.revision,&service.instance,&job.token]).await.map_err(unavailable)?.is_some() {
		tx.execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,evidence_level,limits,verified_at,probe_version,reason) VALUES($1,$2,$3,$4,'native_policy',$5,'configuration_write','{}',clock_timestamp(),'p09-native-policy-v1','Explicit configuration write and readback; no probe mutation') ON CONFLICT(source_id,config_generation,credential_generation,feature,operation,evidence_level) DO UPDATE SET state=excluded.state,verified_at=excluded.verified_at,reason=excluded.reason",&[&job.source,&job.config,&job.credential,&operation,&state]).await.map_err(unavailable)?;
		capture(service,&tx,job.bucket,job.source,true).await?;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}

pub(super) async fn finish(service: &ObjectService, job: &Job, state: &str, actual: Option<&Value>, error: Option<&str>) -> s3s::S3Result<()> {
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let valid:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id JOIN bucket_source b ON b.source_id=s.id AND b.bucket_id=$4 WHERE s.id=$1 AND s.config_generation=$2 AND c.generation=$3 AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted FOR SHARE OF b,s,c)", &[&job.source,&job.config,&job.credential,&job.bucket]).await.map_err(unavailable)?.get(0);
	let state = if valid { state } else { "blocked" };
	let error = if valid { error } else { Some("SourceGenerationChanged") };
	let actual = if valid { actual } else { None };
	let changed=tx.execute("UPDATE native_policy_application a SET state=$6,actual=COALESCE($7,actual),actual_checked_at=CASE WHEN $7::jsonb IS NOT NULL THEN clock_timestamp() ELSE actual_checked_at END,last_error=$8,request_phase=CASE WHEN $8='NativePolicyOutcomeUnknown' THEN 'unknown' ELSE 'complete' END,applied_revision=CASE WHEN $6='applied' THEN desired_revision ELSE applied_revision END,applied_at=CASE WHEN $6='applied' THEN clock_timestamp() ELSE applied_at END,lease_owner=NULL,lease_until=NULL,next_attempt_at=clock_timestamp()+interval '30 seconds',next_audit_at=clock_timestamp()+p.native_audit_interval_seconds*interval '1 second' FROM bucket_policy p WHERE a.bucket_id=$1 AND a.source_id=$2 AND a.desired_revision=$3 AND a.lease_owner=$4 AND a.lease_token=$5 AND a.lease_until>clock_timestamp() AND p.bucket_id=a.bucket_id",&[&job.bucket,&job.source,&job.revision,&service.instance,&job.token,&state,&actual,&error]).await.map_err(unavailable)?;
	if changed == 1 {
		if state == "blocked" {
			tx.execute("UPDATE source_operation o SET state='failed',report=jsonb_build_object('reason','NativePolicyBlocked','cleanup','clean') FROM bucket_source b WHERE b.bucket_id=$1 AND b.source_id=$2 AND b.applied_state='initializing' AND o.kind='source_attach' AND o.bucket_id=b.bucket_id AND o.source_id=b.source_id AND o.state='running'", &[&job.bucket,&job.source]).await.map_err(unavailable)?;
			tx.execute(
				"UPDATE bucket_source SET applied_state='blocked' WHERE bucket_id=$1 AND source_id=$2 AND applied_state='initializing'",
				&[&job.bucket, &job.source],
			)
			.await
			.map_err(unavailable)?;
		}
		tx.execute("UPDATE source_operation o SET state=CASE WHEN EXISTS(SELECT 1 FROM native_policy_application a WHERE a.operation_id=o.id AND a.state<>'applied') THEN 'failed' ELSE 'succeeded' END,report=jsonb_build_object('cleanup','clean','nativePolicy','readback','unknownOutcomes',(SELECT count(*) FROM native_policy_attempt WHERE bucket_id=o.bucket_id AND state IN ('dispatched','unknown'))) WHERE o.id=(SELECT operation_id FROM native_policy_application WHERE bucket_id=$1 AND source_id=$2) AND NOT EXISTS(SELECT 1 FROM native_policy_application a WHERE a.operation_id=o.id AND a.state='pending')",&[&job.bucket,&job.source]).await.map_err(unavailable)?;
		capture(service, &tx, job.bucket, job.source, true).await?;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}
