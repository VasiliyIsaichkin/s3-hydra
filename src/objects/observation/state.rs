use super::{ObjectService, unavailable};
use deadpool_postgres::Transaction;
use uuid::Uuid;

pub(super) struct Job {
	pub source: Uuid,
	pub binding: Uuid,
	pub bucket: Uuid,
	pub scan: Uuid,
	pub token: i64,
	pub epoch: i64,
	pub config: i64,
	pub credential: i64,
	pub baseline: bool,
	pub recheck: bool,
	pub observe: bool,
	pub recovery_walk: bool,
	pub cursor: Option<String>,
	pub key: Option<Vec<u8>>,
	pub stage: String,
	pub snapshot: serde_json::Value,
	pub candidate: Option<Uuid>,
	pub candidate_mtime: Option<f64>,
	pub version_cursor: Option<String>,
}

pub(super) async fn mode(service: &ObjectService, job: &Job) -> s3s::S3Result<crate::objects::version_mode::Mode> {
	use crate::objects::version_mode::Mode;
	if !job.recovery_walk {
		return crate::objects::version_mode::resolve(service, job.bucket).await;
	}
	// Recovery already read this source's actual setting. An unrelated binding
	// may be unavailable; it must not prevent this source's read-only enumeration.
	let row=service.pools.background.get().await.map_err(unavailable)?.query_opt("SELECT r.native_mode FROM hydra.recovery_binding_scan r JOIN observation_checkpoint c ON c.binding_id=r.binding_id AND c.requested_operation=r.child_operation WHERE r.binding_id=$1 AND r.source_id=$2 AND r.config_generation=$3 AND r.credential_generation=$4 AND r.mode_epoch=$5 AND r.state='running' AND r.generation=current_setting('hydra.projection_generation')::bigint AND hydra.hydra_observation_allowed(r.bucket_id,r.binding_id)", &[&job.binding,&job.source,&job.config,&job.credential,&job.epoch]).await.map_err(unavailable)?.ok_or_else(||s3s::s3_error!(OperationAborted))?;
	match row.get::<_, Option<String>>(0).as_deref() {
		Some("never_enabled") => Ok(Mode::Never),
		Some("enabled") => Ok(Mode::Enabled),
		Some("suspended") => Ok(Mode::Suspended),
		_ => Err(s3s::s3_error!(ServiceUnavailable)),
	}
}

pub(super) async fn claim(service: &ObjectService, binding: Option<Uuid>) -> s3s::S3Result<Option<Job>> {
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	tx.query_one("SELECT pg_advisory_xact_lock(3829910774)", &[]).await.map_err(unavailable)?;
	// The lock and count make this a site-wide ceiling, not a per-process semaphore.
	let active: i64 = tx
		.query_one("SELECT count(*) FROM observation_checkpoint WHERE lease_until>clock_timestamp()", &[])
		.await
		.map_err(unavailable)?
		.get(0);
	if active >= service.observation.max_active_scans as i64 {
		return Ok(None);
	}
	let row=tx.query_opt("SELECT o.source_id,b.id,b.bucket_id,o.scan_id,o.mode_epoch,s.config_generation,c.generation,o.baseline_epoch,b.observe_external,o.cursor,o.key_cursor,o.phase,o.config_generation,o.credential_generation,o.stage,o.baseline,(o.next_scan_at<=clock_timestamp() OR o.requested_operation IS NOT NULL OR o.baseline_epoch IS DISTINCT FROM o.mode_epoch),o.candidate_cursor,extract(epoch FROM o.candidate_mtime)::double precision,o.version_cursor,EXISTS(SELECT 1 FROM hydra.recovery_binding_scan r WHERE r.binding_id=b.id AND r.child_operation=o.requested_operation AND r.state='running' AND r.generation=current_setting('hydra.projection_generation')::bigint) FROM observation_checkpoint o JOIN bucket_source b ON b.id=o.binding_id JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE hydra.hydra_observation_allowed(b.bucket_id,b.id) AND ($1::uuid IS NULL OR b.id=$1) AND b.desired_enabled AND b.applied_state='active' AND NOT s.deleted AND NOT c.deleted AND o.next_run_at<=clock_timestamp() AND (o.lease_until IS NULL OR o.lease_until<=clock_timestamp()) ORDER BY o.next_run_at,o.source_id FOR UPDATE OF o SKIP LOCKED LIMIT 1",&[&binding]).await.map_err(unavailable)?;
	let Some(row) = row else {
		return Ok(None);
	};
	let generations_changed = row.get::<_, i64>(12) != row.get::<_, i64>(5) || row.get::<_, i64>(13) != row.get::<_, i64>(6);
	let fresh = row.get::<_, String>(11) == "idle" && row.get::<_, bool>(16) || generations_changed;
	let recheck = !fresh && (row.get::<_, String>(11) == "idle" || row.get::<_, String>(14) == "retry");
	let epoch: i64 = row.get(4);
	let baseline = row.get::<_, Option<i64>>(7) != Some(epoch) && row.get::<_, bool>(8);
	let scan = if fresh { Uuid::new_v4() } else { row.get(3) };
	let source: Uuid = row.get(0);
	let config: i64 = row.get(5);
	let credential: i64 = row.get(6);
	let token=tx.query_one("UPDATE observation_checkpoint SET scan_id=$3,phase=$4,config_generation=$5,credential_generation=$6,lease_owner=$2,lease_token=lease_token+1,lease_until=clock_timestamp()+interval '60 seconds',started_at=CASE WHEN $7 THEN clock_timestamp() ELSE started_at END,cursor=CASE WHEN $7 THEN NULL ELSE cursor END,version_cursor=CASE WHEN $7 THEN NULL ELSE version_cursor END,candidate_cursor=CASE WHEN $7 OR $8 THEN NULL ELSE candidate_cursor END,candidate_mtime=CASE WHEN $7 OR $8 THEN NULL ELSE candidate_mtime END,key_cursor=CASE WHEN $7 OR $8 THEN NULL ELSE key_cursor END,stage=CASE WHEN $7 THEN 'current' WHEN $8 THEN 'retry' ELSE stage END,baseline=CASE WHEN $7 THEN baseline-'pendingPage' ELSE baseline END,pages=CASE WHEN $7 THEN 0 ELSE pages END,objects_listed=CASE WHEN $7 THEN 0 ELSE objects_listed END,last_error=NULL WHERE source_id=$1 RETURNING lease_token",&[&source,&service.instance,&scan,&if baseline{"baseline"}else{"scan"},&config,&credential,&fresh,&recheck]).await.map_err(unavailable)?.get(0);
	tx.commit().await.map_err(unavailable)?;
	Ok(Some(Job {
		source,
		binding: row.get(1),
		bucket: row.get(2),
		scan,
		token,
		epoch,
		config,
		credential,
		baseline,
		recheck,
		observe: row.get(8),
		recovery_walk: row.get(20),
		cursor: if fresh { None } else { row.get(9) },
		key: if fresh { None } else { row.get(10) },
		stage: if fresh {
			"current".into()
		} else if recheck {
			"retry".into()
		} else {
			row.get(14)
		},
		snapshot: row.get::<_, serde_json::Value>(15)["pendingPage"].clone(),
		candidate: if fresh || recheck { None } else { row.get(17) },
		candidate_mtime: if fresh || recheck { None } else { row.get(18) },
		version_cursor: if fresh { None } else { row.get(19) },
	}))
}

pub(super) async fn delay(service: &ObjectService) -> s3s::S3Result<std::time::Duration> {
	let next:Option<f64>=service.pools.background.get().await.map_err(unavailable)?.query_one("SELECT extract(epoch FROM min(GREATEST(o.next_run_at,COALESCE(o.lease_until,o.next_run_at)))-clock_timestamp())::double precision FROM observation_checkpoint o JOIN bucket_source b ON b.id=o.binding_id WHERE b.desired_enabled AND b.applied_state='active'", &[]).await.map_err(unavailable)?.get(0);
	let fallback = service.observation.queue_poll_interval;
	Ok(next
		.filter(|s| s.is_finite() && *s > 0.0)
		.map(std::time::Duration::from_secs_f64)
		.unwrap_or(fallback)
		.min(fallback))
}

pub(super) async fn guard(tx: &Transaction<'_>, service: &ObjectService, job: &Job) -> s3s::S3Result<()> {
	if !tx
		.query_one("SELECT hydra.hydra_observation_allowed($1,$2)", &[&job.bucket, &job.binding])
		.await
		.map_err(unavailable)?
		.get::<_, bool>(0)
	{
		return Err(s3s::s3_error!(OperationAborted));
	}
	// Management takes the bucket before binding/checkpoint. Match that order;
	// this shared lock is held only for a short metadata transaction, never I/O.
	tx.query_opt("SELECT id FROM virtual_bucket WHERE id=$1 AND NOT deleted FOR SHARE", &[&job.bucket])
		.await
		.map_err(unavailable)?
		.ok_or_else(|| s3s::s3_error!(OperationAborted))?;
	let valid=tx.query_opt("SELECT o.source_id FROM observation_checkpoint o JOIN bucket_source b ON b.id=o.binding_id JOIN source_connection s ON s.id=o.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE o.source_id=$1 AND o.lease_owner=$2 AND o.lease_token=$3 AND o.lease_until>clock_timestamp() AND b.id=$7 AND b.mode_epoch=$4 AND o.mode_epoch=$4 AND s.config_generation=$5 AND c.generation=$6 AND b.desired_enabled AND b.applied_state='active' AND NOT s.deleted AND NOT c.deleted FOR UPDATE OF o FOR SHARE OF b,s,c",&[&job.source,&service.instance,&job.token,&job.epoch,&job.config,&job.credential,&job.binding]).await.map_err(unavailable)?;
	if valid.is_none() {
		return Err(s3s::s3_error!(OperationAborted));
	}
	Ok(())
}

pub(super) async fn rate(service: &ObjectService, job: &Job, head: bool) -> s3s::S3Result<()> {
	super::priority::yield_to_foreground(service).await;
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	guard(&tx, service, job).await?;
	let sql = if head {
		"UPDATE observation_checkpoint SET head_after=GREATEST(head_after,clock_timestamp())+$2::double precision*interval '1 second' WHERE source_id=$1 RETURNING GREATEST(0,extract(epoch FROM head_after-clock_timestamp())::double precision-$2)"
	} else {
		"UPDATE observation_checkpoint SET list_after=GREATEST(list_after,clock_timestamp())+$2::double precision*interval '1 second' WHERE source_id=$1 RETURNING GREATEST(0,extract(epoch FROM list_after-clock_timestamp())::double precision-$2)"
	};
	let gap = 1.0
		/ if head {
			service.observation.head_per_second as f64
		} else {
			service.observation.list_per_second as f64
		};
	let wait: f64 = tx.query_one(sql, &[&job.source, &gap]).await.map_err(unavailable)?.get(0);
	tx.commit().await.map_err(unavailable)?;
	drop(db);
	tokio::time::sleep(std::time::Duration::from_secs_f64(wait.max(0.0))).await;
	Ok(())
}
