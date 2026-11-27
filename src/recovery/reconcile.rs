//! A rejoin schedules the existing bounded observer; it never enables unrelated workers.
use super::{
	operations::{self, Lease},
	worker::Worker,
};
use crate::{
	objects::{observation, registry::Source},
	state::{Result, StateError},
};
use serde_json::json;
use uuid::Uuid;
mod dirty;
mod inputs;

pub(super) async fn step(worker: &Worker, lease: &Lease) -> Result<()> {
	let pool = &worker.management.recovery_pool;
	let mut db = pool.get().await?;
	let generation = db.projection_generation().ok_or(StateError::Configuration)?;
	let authorized = if lease.kind == "rejoin_snapshot" {
		db.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.projection_generation WHERE generation=$1 AND recovery_operation_id=$2 AND state='active')",
			&[&generation, &lease.id],
		)
		.await?
		.get::<_, bool>(0)
	} else {
		let remote = lease.remote.ok_or(StateError::Configuration)?;
		let epoch = lease.progress["journalEpoch"]
			.as_str()
			.and_then(|s| Uuid::parse_str(s).ok())
			.ok_or(StateError::Peer("RECOVERY_JOURNAL_PROOF_REQUIRED"))?;
		let through = lease.progress["journalThrough"]
			.as_str()
			.and_then(|s| s.parse::<i64>().ok())
			.filter(|n| *n >= 0)
			.ok_or(StateError::Peer("RECOVERY_JOURNAL_PROOF_REQUIRED"))?;
		generation == lease.expected_generation
			&& db
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM peer_state p LEFT JOIN hydra.peer_transport_segment t ON t.producer_site=p.remote_site_id AND t.epoch=p.remote_epoch AND t.generation=current_setting('hydra.projection_generation')::bigint WHERE p.remote_site_id=$1 AND p.remote_epoch=$2 AND GREATEST(p.applied_seq,COALESCE(t.applied_through,0))>=$3)",
					&[&remote, &epoch, &through],
				)
				.await?
				.get::<_, bool>(0)
	};
	if !authorized {
		return Err(StateError::Peer("RECOVERY_PROJECTION_CHANGED"));
	}
	let tx = db.transaction().await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	let valid = tx.query_opt("SELECT id FROM hydra.recovery_operation WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND phase='reconcile' FOR UPDATE", &[&lease.id,&lease.worker,&lease.token]).await?;
	if valid.is_none() {
		return Err(StateError::StaleLease);
	}
	// INSERT SELECT keeps memory constant even for many bindings. Each binding owns its checkpoint.
	tx.execute("INSERT INTO hydra.recovery_binding_scan(operation_id,binding_id,bucket_id,source_id,generation,config_generation,credential_generation,mode_epoch,child_operation) SELECT $1,b.id,b.bucket_id,b.source_id,$2,s.config_generation,c.generation,b.mode_epoch,gen_random_uuid() FROM bucket_source b JOIN virtual_bucket v ON v.id=b.bucket_id JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE b.desired_enabled AND NOT v.deleted AND NOT s.deleted AND NOT c.deleted ON CONFLICT(operation_id,binding_id) DO NOTHING", &[&lease.id,&generation]).await?;
	inputs::refresh(&tx, lease).await?;
	tx.commit().await?;
	let next = db.query_opt("SELECT binding_id,bucket_id,source_id,child_operation,state,config_generation,credential_generation,mode_epoch,native_mode FROM hydra.recovery_binding_scan WHERE operation_id=$1 AND state<>'complete' AND next_attempt_at<=clock_timestamp() ORDER BY next_attempt_at,binding_id LIMIT 1", &[&lease.id]).await?;
	let Some(row) = next else {
		let unfinished: bool = db
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM hydra.recovery_binding_scan WHERE operation_id=$1 AND state<>'complete')",
				&[&lease.id],
			)
			.await?
			.get(0);
		drop(db);
		if unfinished {
			return operations::defer(pool, lease, "RECOVERY_SOURCE_PENDING", std::time::Duration::from_secs(1)).await;
		}
		let Some(mut progress) = dirty::step(worker, lease, generation).await? else {
			return operations::release(pool, lease).await;
		};
		progress["s3Reconciled"] = json!(true);
		progress["reconciliationGeneration"] = json!(generation.to_string());
		// The final pass must include changes committed during the S3 walk.
		if let Some(fields) = progress.as_object_mut() {
			fields.remove("donorThrough");
			fields.remove("localEnqueueBarrier");
		}
		operations::advance(pool, lease, "catchup", &progress).await?;
		return operations::release(pool, lease).await;
	};
	let binding: Uuid = row.get(0);
	drop(db);
	match drive_binding(worker, lease, generation, &row).await {
		Ok(()) => {
			pool.get()
				.await?
				.execute(
					"UPDATE hydra.recovery_binding_scan SET safe_error=NULL,next_attempt_at=clock_timestamp() WHERE operation_id=$1 AND binding_id=$2",
					&[&lease.id, &binding],
				)
				.await?;
		}
		Err(StateError::Peer(code))
			if code.starts_with("RECOVERY_SOURCE_")
				|| matches!(
					code,
					"RECOVERY_VERSIONING_UNAVAILABLE"
						| "RECOVERY_VERSIONING_UNKNOWN"
						| "RECOVERY_OBSERVER_BUSY"
						| "RECOVERY_NATIVE_MODE_CHANGED"
						| "RECOVERY_OBSERVATION_UNAVAILABLE"
				) =>
		{
			pool.get().await?.execute("UPDATE hydra.recovery_binding_scan r SET safe_error=$3,next_attempt_at=clock_timestamp()+interval '30 seconds' FROM hydra.recovery_operation p WHERE r.operation_id=$1 AND r.binding_id=$2 AND p.id=r.operation_id AND p.owner_instance=$4 AND p.lease_token=$5 AND p.lease_until>clock_timestamp()", &[&lease.id,&binding,&code,&lease.worker,&lease.token]).await?;
		}
		Err(error) => return Err(error),
	}
	operations::release(pool, lease).await
}

async fn drive_binding(worker: &Worker, lease: &Lease, generation: i64, row: &tokio_postgres::Row) -> Result<()> {
	let service = worker.objects.as_ref().ok_or(StateError::Peer("RECOVERY_OBJECT_SERVICE_REQUIRED"))?;
	let pool = &worker.management.recovery_pool;
	let binding: Uuid = row.get(0);
	let bucket: Uuid = row.get(1);
	let source_id: Uuid = row.get(2);
	let child: Uuid = row.get(3);
	let config: i64 = row.get(5);
	let credential: i64 = row.get(6);
	let mode_epoch: i64 = row.get(7);
	let source = service
		.registry
		.inventory_source(service, bucket, source_id)
		.await
		.map_err(|_| StateError::Peer("RECOVERY_SOURCE_UNAVAILABLE"))?;
	if source.projection != generation || source.config != config || source.credential != credential {
		return Err(StateError::Peer("RECOVERY_SOURCE_CHANGED"));
	}
	if row.get::<_, String>(4) == "pending" {
		let native_mode = read_mode(&source).await?;
		let mut db = pool.get().await?;
		let tx = db.transaction().await?;
		tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
		let cp=tx.query_opt("SELECT o.source_id,p.effective_versioning FROM observation_checkpoint o JOIN bucket_source b ON b.id=o.binding_id JOIN bucket_policy p ON p.bucket_id=b.bucket_id JOIN source_connection s ON s.id=o.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE b.id=$1 AND b.mode_epoch=$2 AND s.config_generation=$3 AND c.generation=$4 AND b.applied_state='active' AND (o.lease_until IS NULL OR o.lease_until<=clock_timestamp()) AND o.requested_operation IS NULL FOR UPDATE OF o FOR SHARE OF b,s,c,p", &[&binding,&mode_epoch,&config,&credential]).await?.ok_or(StateError::Peer("RECOVERY_OBSERVER_BUSY"))?;
		if cp.get::<_, String>(1) != native_mode {
			return Err(StateError::Peer("RECOVERY_NATIVE_MODE_CHANGED"));
		}
		tx.execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,evidence_level,verified_at,probe_version,reason) VALUES($1,$2,$3,'GetBucketVersioning',$4,'supported','configuration_read',clock_timestamp(),'p13-read','RecoveryReadback') ON CONFLICT(source_id,config_generation,credential_generation,operation,feature,evidence_level) DO UPDATE SET state='supported',verified_at=excluded.verified_at", &[&source_id,&config,&credential,&format!("native_{native_mode}")]).await?;
		tx.execute(
			"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'recovery_rescan','running')",
			&[&child, &source_id, &bucket],
		)
		.await?;
		tx.execute("UPDATE observation_checkpoint SET phase='idle',stage='current',cursor=NULL,version_cursor=NULL,key_cursor=NULL,candidate_cursor=NULL,candidate_mtime=NULL,requested_operation=$2,next_scan_at=clock_timestamp(),next_run_at=clock_timestamp(),baseline=baseline-'pendingPage',last_error=NULL WHERE binding_id=$1", &[&binding,&child]).await?;
		tx.execute(
			"UPDATE hydra.recovery_binding_scan SET state='running',native_mode=$3 WHERE operation_id=$1 AND binding_id=$2",
			&[&lease.id, &binding, &native_mode],
		)
		.await?;
		tx.commit().await?;
	} else {
		observation::pending_binding(service, Some(binding))
			.await
			.map_err(|_| StateError::Peer("RECOVERY_OBSERVATION_UNAVAILABLE"))?;
		let db = pool.get().await?;
		db.execute("UPDATE hydra.recovery_binding_scan r SET state='complete' WHERE r.operation_id=$1 AND r.binding_id=$2 AND EXISTS(SELECT 1 FROM source_operation o WHERE o.id=r.child_operation AND o.state='succeeded') AND NOT EXISTS(SELECT 1 FROM observed_object o WHERE o.source_id=r.source_id AND o.observation_generation=r.mode_epoch AND o.candidate_state IN ('pending','blocked'))", &[&lease.id,&binding]).await?;
	}
	Ok(())
}

async fn read_mode(source: &Source) -> Result<&'static str> {
	let mode = source
		.native
		.client
		.get_bucket_versioning()
		.bucket(&source.native.descriptor.bucket)
		.send()
		.await
		.map_err(|_| StateError::Peer("RECOVERY_VERSIONING_UNAVAILABLE"))?;
	match mode.status().map(|s| s.as_str()) {
		None => Ok("never_enabled"),
		Some("Enabled") => Ok("enabled"),
		Some("Suspended") => Ok("suspended"),
		_ => Err(StateError::Peer("RECOVERY_VERSIONING_UNKNOWN")),
	}
}
