use super::{
	ObjectService,
	state::{self, Job},
	unavailable,
};
use crate::objects::registry::Source;
use deadpool_postgres::Transaction;
use std::sync::Arc;
use uuid::Uuid;

pub(super) async fn remember(tx: &Transaction<'_>, job: &Job, keys: &[Vec<u8>]) -> s3s::S3Result<()> {
	if keys.is_empty() {
		return Ok(());
	}
	tx.execute("INSERT INTO observed_object(source_id,key_bytes,observation_generation,observed_from,observed_until,origin_time_kind,candidate_id,candidate_state,last_error,verification_kind,next_verify_at,verify_attempts) SELECT $1,k,$2,clock_timestamp(),clock_timestamp(),'observed',$3,'pending','AuthoritativeVerificationUnavailable','authority',clock_timestamp()+interval '30 seconds',1 FROM unnest($4::bytea[]) k ON CONFLICT(source_id,key_bytes,native_version_id,observation_generation) DO UPDATE SET candidate_state='pending',verification_kind='authority',last_error=excluded.last_error,next_verify_at=clock_timestamp()+LEAST(3600,30*power(2,LEAST(observed_object.verify_attempts,7)))::double precision*interval '1 second',verify_attempts=observed_object.verify_attempts+1", &[&job.source,&job.epoch,&job.scan,&keys]).await.map_err(unavailable)?;
	Ok(())
}

/// Bounded failed-key retry; it does not restart the full catalogue walk.
pub(super) async fn pending(service: &Arc<ObjectService>, job: &Job, source: &Source) -> s3s::S3Result<()> {
	let rows=service.pools.background.get().await.map_err(unavailable)?.query("SELECT id,key_bytes FROM observed_object WHERE source_id=$1 AND observation_generation=$2 AND verification_kind='authority' AND candidate_state='pending' AND next_verify_at<=clock_timestamp() ORDER BY next_verify_at,key_bytes LIMIT 32", &[&job.source,&job.epoch]).await.map_err(unavailable)?;
	for candidate in rows {
		let id: Uuid = candidate.get(0);
		let key: Vec<u8> = candidate.get(1);
		let row=service.pools.background.get().await.map_err(unavailable)?.query_opt("SELECT h.key_bytes,h.head_revision_id,h.state,r.bytes_count,r.metadata,p.native_etag,p.native_version_id,r.sha256,p.state FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id LEFT JOIN replica_state p ON p.revision_id=r.id AND p.source_id=$1 WHERE h.bucket_id=$2 AND h.key_bytes=$3 AND h.state IN ('live','deleted','payload_lost')", &[&job.source,&job.bucket,&key]).await.map_err(unavailable)?;
		let accepted = match row {
			Some(row) => super::authority::one(service, job, source, &row).await.is_ok(),
			None => true,
		};
		let mut db = service.pools.background.get().await.map_err(unavailable)?;
		let tx = db.transaction().await.map_err(unavailable)?;
		state::guard(&tx, service, job).await?;
		if accepted {
			tx.execute("UPDATE observed_object SET candidate_state='accepted',last_error=NULL WHERE id=$1 AND observation_generation=$2 AND verification_kind='authority' AND candidate_state='pending'", &[&id,&job.epoch]).await.map_err(unavailable)?;
		} else {
			remember(&tx, job, &[key]).await?;
		}
		crate::state::commit(tx).await.map_err(unavailable)?;
	}
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	super::apply::finish(&tx, service, job).await?;
	crate::state::commit(tx).await.map_err(unavailable)
}

pub(super) async fn unfinished(tx: &Transaction<'_>, service: &ObjectService, job: &Job) -> s3s::S3Result<bool> {
	let pending:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM observed_object WHERE source_id=$1 AND observation_generation=$2 AND verification_kind='authority' AND candidate_state='pending')", &[&job.source,&job.epoch]).await.map_err(unavailable)?.get(0);
	if !pending {
		return Ok(false);
	}
	tx.execute("UPDATE source_operation SET report=jsonb_build_object('schemaVersion',1,'scan','complete','authoritativeVerification','pending') WHERE id=(SELECT requested_operation FROM observation_checkpoint WHERE source_id=$1) AND state='running'", &[&job.source]).await.map_err(unavailable)?;
	tx.execute("UPDATE observation_checkpoint SET phase='failed',stage='authority_retry',key_cursor=NULL,candidate_cursor=NULL,candidate_mtime=NULL,last_error='AuthoritativeVerificationPending',lease_owner=NULL,lease_until=NULL,next_run_at=(SELECT min(next_verify_at) FROM observed_object v WHERE v.source_id=$1 AND v.observation_generation=$4 AND v.verification_kind='authority' AND v.candidate_state='pending') WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3", &[&job.source,&service.instance,&job.token,&job.epoch]).await.map_err(unavailable)?;
	Ok(true)
}
