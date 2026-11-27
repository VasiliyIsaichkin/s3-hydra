use super::{ObjectService, model::unavailable};
use crate::state::types::{JobLease, Lease};
use s3s::S3Result;
use uuid::Uuid;

pub struct Prepared {
	pub job: JobLease,
	pub lease: Lease,
	pub revision: Uuid,
	pub destination: Uuid,
	pub kind: String,
	pub current: bool,
	pub selection: bool,
	pub observation_scope: Option<(Uuid, i64)>,
}

pub async fn claim(service: &ObjectService) -> S3Result<Option<JobLease>> {
	let db = service.pools.background.get().await.map_err(unavailable)?;
	super::repair_permissions::refresh(&db).await?;
	let row = db
		.query_opt(
			r#"WITH candidate AS (
	 SELECT j.id FROM repair_job j JOIN object_revision r ON r.id=j.revision_id
	 JOIN virtual_bucket v ON v.id=r.bucket_id JOIN bucket_source b ON b.bucket_id=r.bucket_id AND b.source_id=j.destination_source_id
	 WHERE j.kind IN ('repair','delete','delete_version','select_current') AND b.desired_enabled AND b.applied_state='active'
	 AND (j.work_origin IN ('incoming','external_accepted') OR hydra_background_allowed(r.bucket_id))
		 AND NOT EXISTS(SELECT 1 FROM bucket_barrier_slot s WHERE s.bucket_id=r.bucket_id)
	 AND (r.origin_source_id IS NULL OR v.inventory_complete)
	 AND ((j.state='ready' AND j.next_attempt_at<=clock_timestamp()) OR (j.state='leased' AND j.lease_until<=clock_timestamp()))
	 AND NOT EXISTS (
	   SELECT 1 FROM source_backpressure p JOIN source_connection s ON s.id=p.source_id
	   JOIN backend_credential c ON c.profile_id=s.credential_id
	   WHERE p.source_id=j.destination_source_id AND p.config_generation=s.config_generation
	   AND p.credential_generation=c.generation AND p.strikes>0
	   AND GREATEST(p.retry_at,p.next_dispatch_at)>clock_timestamp())
	 AND (j.kind<>'select_current' OR NOT EXISTS(
	   SELECT 1 FROM repair_job d JOIN object_revision deleted ON deleted.id=d.revision_id
	   WHERE d.kind='delete_version' AND d.state<>'complete' AND d.destination_source_id=j.destination_source_id
	   AND deleted.bucket_id=r.bucket_id AND deleted.key_bytes=r.key_bytes))
	 AND (j.kind='delete_version' OR NOT EXISTS (
	   SELECT 1 FROM repair_job prior JOIN object_revision old ON old.id=prior.revision_id
	   JOIN object_version retained ON retained.revision_id=old.id AND retained.removed_at IS NULL
	   WHERE prior.destination_source_id=j.destination_source_id AND prior.kind IN ('repair','delete')
	   AND (prior.state IN ('ready','leased') OR (prior.state='blocked' AND j.kind<>'select_current'))
	   AND old.bucket_id=r.bucket_id AND old.key_bytes=r.key_bytes
	   AND COALESCE(retained.history_order,old.logical_order)<COALESCE((SELECT history_order FROM object_version WHERE revision_id=r.id),r.logical_order)
	 )) ORDER BY j.next_attempt_at,j.id FOR UPDATE OF j SKIP LOCKED LIMIT 1
	 ) UPDATE repair_job j SET state='leased',lease_owner=$1,lease_token=j.lease_token+1,
	 lease_until=clock_timestamp()+interval '10 seconds',attempt_count=j.attempt_count+1,recheck_requested=false
	 FROM candidate c WHERE j.id=c.id RETURNING j.id,j.lease_token,j.attempt_count"#,
			&[&service.instance],
		)
		.await
		.map_err(unavailable)?;
	Ok(row.map(|r| JobLease {
		id: r.get(0),
		owner: service.instance,
		token: r.get(1),
		attempt: r.get(2),
	}))
}

pub async fn prepare(service: &ObjectService, job: &JobLease) -> S3Result<Option<Prepared>> {
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let row = tx
		.query_opt(
			r#"SELECT j.revision_id,j.destination_source_id,r.bucket_id,r.key_bytes,o.id,h.head_revision_id,h.state,j.kind,
	 EXISTS(SELECT 1 FROM object_version v WHERE v.revision_id=r.id AND v.removed_at IS NULL),
	 CASE WHEN j.work_origin='authoritative_restore' THEN j.observation_binding END,j.observation_epoch
	 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id JOIN operation o ON o.result_revision_id=r.id
	 JOIN object_head h ON h.bucket_id=r.bucket_id AND h.key_bytes=r.key_bytes
	 WHERE j.id=$1 AND j.state='leased' AND j.lease_owner=$2 AND j.lease_token=$3 AND j.lease_until>clock_timestamp()"#,
			&[&job.id, &job.owner, &job.token],
		)
		.await
		.map_err(unavailable)?
		.ok_or_else(|| s3s::s3_error!(OperationAborted))?;
	let revision: Uuid = row.get(0);
	let head_state: String = row.get(6);
	let exact = row.get::<_, String>(7) == "delete_version";
	let retained: bool = row.get(8);
	let selection = row.get::<_, String>(7) == "select_current";
	let observation_scope = row.get::<_, Option<Uuid>>(9).zip(row.get::<_, Option<i64>>(10));
	if !super::observation::authority::scope_guard(&tx, observation_scope).await? {
		tx.execute("UPDATE repair_job SET state='complete',blocked_reason='observation_mode_changed',lease_owner=NULL,lease_until=NULL WHERE id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.id,&job.owner,&job.token]).await.map_err(unavailable)?;
		crate::state::commit(tx).await.map_err(unavailable)?;
		return Ok(None);
	}
	if (!exact && (selection || !retained) && row.get::<_, Option<Uuid>>(5) != Some(revision)) || !matches!(head_state.as_str(), "live" | "deleted") {
		tx.execute(
			"UPDATE repair_job SET state='complete',blocked_reason='superseded',lease_owner=NULL,lease_until=NULL WHERE id=$1 AND lease_owner=$2 AND lease_token=$3",
			&[&job.id, &job.owner, &job.token],
		)
		.await
		.map_err(unavailable)?;
		crate::state::commit(tx).await.map_err(unavailable)?;
		return Ok(None);
	}
	let bucket: Uuid = row.get(2);
	let key: Vec<u8> = row.get(3);
	let operation: Uuid = row.get(4);
	tx.execute("INSERT INTO object_lease(bucket_id,key_bytes,key_hash,owner_instance,token,expires_at,operation_id,phase) SELECT $1,$2,key_hash,$3,0,'epoch',$4,'repair' FROM object_revision WHERE id=$5 ON CONFLICT(bucket_id,key_bytes) DO NOTHING",&[&bucket,&key,&job.owner,&operation,&revision]).await.map_err(unavailable)?;
	let token=tx.query_opt("UPDATE object_lease SET owner_instance=$3,token=token+1,expires_at=clock_timestamp()+interval '10 seconds',operation_id=$4,phase='repair' WHERE bucket_id=$1 AND key_bytes=$2 AND expires_at<=clock_timestamp() RETURNING token", &[&bucket,&key,&job.owner,&operation]).await.map_err(unavailable)?.ok_or_else(||s3s::s3_error!(OperationAborted))?.get(0);
	let pending:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND (m.request_phase IN ('publish_armed','publish_dispatched','native_completed') OR (m.completion_authorized AND m.request_phase IN ('create_dispatched','staging'))))", &[&bucket,&key]).await.map_err(unavailable)?.get(0);
	if pending {
		return Err(s3s::s3_error!(OperationAborted));
	}
	// Recheck after acquiring the per-Key guard; no snapshot may overwrite a successor.
	if tx
		.query_opt(
			r#"SELECT j.id FROM repair_job j JOIN object_revision r ON r.id=j.revision_id
	 JOIN object_head h ON h.bucket_id=r.bucket_id AND h.key_bytes=r.key_bytes
	 WHERE j.id=$1 AND j.state='leased' AND j.lease_owner=$2 AND j.lease_token=$3 AND j.lease_until>clock_timestamp()
	 AND h.state IN ('live','deleted') AND ($4 OR h.head_revision_id=j.revision_id
	 OR EXISTS(SELECT 1 FROM object_version v WHERE v.revision_id=r.id AND v.removed_at IS NULL))
	 FOR UPDATE OF j"#,
			&[&job.id, &job.owner, &job.token, &exact],
		)
		.await
		.map_err(unavailable)?
		.is_none()
	{
		return Err(s3s::s3_error!(OperationAborted));
	}
	crate::state::commit(tx).await.map_err(unavailable)?;
	Ok(Some(Prepared {
		job: job.clone(),
		lease: Lease {
			operation,
			bucket,
			key,
			owner: job.owner,
			token,
			dispatch_token: token,
		},
		revision,
		destination: row.get(1),
		current: row.get::<_, Option<Uuid>>(5) == Some(revision),
		selection,
		observation_scope,
		kind: if selection && head_state == "deleted" {
			"delete".to_owned()
		} else {
			row.get(7)
		},
	}))
}

pub async fn release(service: &ObjectService, lease: &Lease) {
	if let Ok(db) = service.pools.background.get().await {
		let _ = db
			.execute(
				"UPDATE object_lease SET expires_at=clock_timestamp(),phase='repair_finished' WHERE operation_id=$1 AND owner_instance=$2 AND token=$3",
				&[&lease.operation, &lease.owner, &lease.token],
			)
			.await;
	}
}

pub fn pulse(service: std::sync::Arc<ObjectService>, job: JobLease, lease: Lease) -> super::state::Renewal {
	super::state::Renewal(tokio::spawn(async move {
		loop {
			tokio::time::sleep(std::time::Duration::from_secs(3)).await;
			if crate::state::operations::renew(&service.pools.background, &lease, 10_000).await.is_err() {
				break;
			}
			let Ok(db) = service.pools.background.get().await else {
				break;
			};
			if db.execute("UPDATE repair_job SET lease_until=clock_timestamp()+interval '10 seconds' WHERE id=$1 AND lease_owner=$2 AND lease_token=$3 AND state='leased' AND lease_until>clock_timestamp()", &[&job.id,&job.owner,&job.token]).await.ok()!=Some(1){break;}
		}
	}))
}
