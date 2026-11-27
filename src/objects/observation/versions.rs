use super::{
	ObjectService,
	state::{self, Job},
	unavailable,
};
use crate::objects::registry::Source;
use aws_sdk_s3::error::ProvideErrorMetadata;
use std::sync::Arc;
use uuid::Uuid;

pub(super) async fn page(service: &Arc<ObjectService>, job: &Job, source: &Source) -> s3s::S3Result<()> {
	state::rate(service, job, false).await?;
	let list = source
		.native
		.client
		.list_object_versions()
		.bucket(&source.native.descriptor.bucket)
		.max_keys(service.observation.page_size as i32)
		.set_key_marker(job.cursor.clone())
		.set_version_id_marker(job.version_cursor.clone())
		.send()
		.await
		.map_err(unavailable)?;
	let more = list.is_truncated() == Some(true);
	let cursor = list.next_key_marker().map(str::to_owned);
	let version_cursor = list.next_version_id_marker().map(str::to_owned);
	if more && (cursor.is_none() || (cursor == job.cursor && version_cursor == job.version_cursor))
		|| list.versions().len() + list.delete_markers().len() > service.observation.page_size
	{
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let page = super::version_page::VersionPage::new(&list, job.key.as_deref(), service.observation.page_size)?;
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	page.remember(&tx, job.source, job.epoch, job.scan, job.baseline).await?;
	if more {
		let key = page.keys.last().map(Vec::as_slice);
		tx.execute("UPDATE observation_checkpoint SET cursor=$4,version_cursor=$5,key_cursor=$6,pages=pages+1,objects_listed=objects_listed+$7,lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token,&cursor,&version_cursor,&key,&(page.keys.len() as i64)]).await.map_err(unavailable)?;
	} else if job.baseline {
		tx.execute(
			"UPDATE observation_checkpoint SET pages=pages+1,objects_listed=objects_listed+$2 WHERE source_id=$1",
			&[&job.source, &(page.keys.len() as i64)],
		)
		.await
		.map_err(unavailable)?;
		super::apply::finish(&tx, service, job).await?;
	} else {
		tx.execute("UPDATE observation_checkpoint SET stage='versions_confirm',completed_scan_id=$4,cursor=NULL,version_cursor=NULL,key_cursor=NULL,candidate_cursor=NULL,candidate_mtime=NULL,pages=pages+1,objects_listed=objects_listed+$5,lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token,&job.scan,&(page.keys.len() as i64)]).await.map_err(unavailable)?;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}

/// Exact presence audit of known mappings, after successful full enumeration.
/// No seen-at writes on unchanged rows; its point-request cost is explicit.
pub(super) async fn audit(service: &Arc<ObjectService>, job: &Job) -> s3s::S3Result<()> {
	let source = service.registry.inventory_source(service, job.bucket, job.source).await?;
	if source.config != job.config || source.credential != job.credential {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let rows=service.pools.background.get().await.map_err(unavailable)?.query("SELECT r.key_bytes,r.id,p.native_version_id,r.kind FROM object_version v JOIN object_revision r ON r.id=v.revision_id JOIN replica_state p ON p.revision_id=r.id AND p.source_id=$1 WHERE r.bucket_id=$2 AND v.removed_at IS NULL AND p.native_version_id IS NOT NULL AND ($4::uuid IS NULL OR (r.key_bytes,r.id)>($3::bytea,$4)) ORDER BY r.key_bytes,r.id LIMIT 16",&[&job.source,&job.bucket,&job.key,&job.candidate]).await.map_err(unavailable)?;
	for row in &rows {
		let key: Vec<u8> = row.get(0);
		let native: String = row.get(2);
		state::rate(service, job, true).await?;
		let point = source
			.native
			.client
			.get_object()
			.bucket(&source.native.descriptor.bucket)
			.key(std::str::from_utf8(&key).map_err(unavailable)?)
			.version_id(&native)
			.range("bytes=0-0")
			.send()
			.await;
		if point.as_ref().is_err_and(|e| {
			(e.code() == Some("NoSuchVersion") || native == "null" && e.code() == Some("NoSuchKey"))
				&& e.raw_response().is_some_and(|r| r.status().as_u16() == 404)
		}) {
			let mut db = service.pools.background.get().await.map_err(unavailable)?;
			let tx = db.transaction().await.map_err(unavailable)?;
			state::guard(&tx, service, job).await?;
			tx.execute("INSERT INTO observed_object(source_id,key_bytes,native_version_id,observation_generation,observed_from,observed_until,origin_time_kind,present,candidate_id,candidate_state,delete_marker) VALUES($1,$2,$3,$4,clock_timestamp(),clock_timestamp(),'observed',false,$5,'pending',$6) ON CONFLICT(source_id,key_bytes,native_version_id,observation_generation) DO UPDATE SET present=false,candidate_state='pending',candidate_id=excluded.candidate_id,next_verify_at=clock_timestamp(),verify_attempts=0 WHERE observed_object.present",&[&job.source,&key,&native,&job.epoch,&job.scan,&(row.get::<_,String>(3)=="delete")]).await.map_err(unavailable)?;
			crate::state::commit(tx).await.map_err(unavailable)?;
		} else if point.is_err_and(|e| {
			!(e.code() == Some("InvalidRange")
				|| e.raw_response()
					.is_some_and(|r| r.status().as_u16() == 405 && r.headers().get("x-amz-delete-marker") == Some("true")))
		}) {
			let mut db = service.pools.background.get().await.map_err(unavailable)?;
			let tx = db.transaction().await.map_err(unavailable)?;
			state::guard(&tx, service, job).await?;
			tx.execute("INSERT INTO observed_object(source_id,key_bytes,native_version_id,observation_generation,observed_from,observed_until,origin_time_kind,candidate_id,candidate_state,verification_kind,last_error,next_verify_at) VALUES($1,$2,$3,$4,clock_timestamp(),clock_timestamp(),'observed',$5,'pending','version_presence','VersionAuditUnavailable',clock_timestamp()+interval '30 seconds') ON CONFLICT(source_id,key_bytes,native_version_id,observation_generation) DO UPDATE SET candidate_state='pending',verification_kind='version_presence',last_error='VersionAuditUnavailable',next_verify_at=clock_timestamp()+interval '30 seconds'", &[&job.source,&key,&native,&job.epoch,&job.scan]).await.map_err(unavailable)?;
			crate::state::commit(tx).await.map_err(unavailable)?;
		}
	}
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	if let Some(row) = rows.last() {
		tx.execute("UPDATE observation_checkpoint SET key_cursor=$4,candidate_cursor=$5,lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token,&row.get::<_,Vec<u8>>(0),&row.get::<_,Uuid>(1)]).await.map_err(unavailable)?;
	} else {
		tx.execute("UPDATE observation_checkpoint SET stage='confirm',key_cursor=NULL,candidate_cursor=NULL,candidate_mtime=NULL,lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token]).await.map_err(unavailable)?;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}

pub(super) async fn verify_presence(service: &Arc<ObjectService>, job: &Job, source: &Source, observed: &super::apply::Observed) -> s3s::S3Result<()> {
	let native = observed.native.as_deref().ok_or_else(|| s3s::s3_error!(OperationAborted))?;
	state::rate(service, job, true).await?;
	let point = source
		.native
		.client
		.get_object()
		.bucket(&source.native.descriptor.bucket)
		.key(std::str::from_utf8(&observed.key).map_err(unavailable)?)
		.version_id(native)
		.range("bytes=0-0")
		.send()
		.await;
	if point.as_ref().is_err_and(|e| {
		(e.code() == Some("NoSuchVersion") || native == "null" && e.code() == Some("NoSuchKey")) && e.raw_response().is_some_and(|r| r.status().as_u16() == 404)
	}) {
		return remove(service, job, source, observed).await;
	}
	if point.is_err_and(|e| {
		!(e.code() == Some("InvalidRange")
			|| e.raw_response()
				.is_some_and(|r| r.status().as_u16() == 405 && r.headers().get("x-amz-delete-marker") == Some("true")))
	}) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	tx.execute(
		"UPDATE observed_object SET candidate_state='ignored',verification_kind='change',last_error=NULL WHERE id=$1 AND observation_generation=$2",
		&[&observed.id, &job.epoch],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}

pub(super) async fn remove(service: &Arc<ObjectService>, job: &Job, source: &Source, observed: &super::apply::Observed) -> s3s::S3Result<()> {
	let native = observed.native.as_deref().ok_or_else(|| s3s::s3_error!(OperationAborted))?;
	state::rate(service, job, true).await?;
	let point = source
		.native
		.client
		.get_object()
		.bucket(&source.native.descriptor.bucket)
		.key(std::str::from_utf8(&observed.key).map_err(unavailable)?)
		.version_id(native)
		.range("bytes=0-0")
		.send()
		.await;
	if !point.is_err_and(|e| {
		(e.code() == Some("NoSuchVersion") || native == "null" && e.code() == Some("NoSuchKey")) && e.raw_response().is_some_and(|r| r.status().as_u16() == 404)
	}) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let db = service.pools.background.get().await.map_err(unavailable)?;
	if super::apply::own_pending(&**db, job.bucket, &observed.key, None).await? {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let target=db.query_opt("SELECT v.revision_id,v.wire_version_id FROM object_version v JOIN replica_state p ON p.revision_id=v.revision_id AND p.source_id=$1 WHERE v.bucket_id=$2 AND v.key_bytes=$3 AND p.native_version_id=$4 AND v.removed_at IS NULL",&[&job.source,&job.bucket,&observed.key,&native]).await.map_err(unavailable)?;
	drop(db);
	let Some(target) = target else {
		let mut db = service.pools.background.get().await.map_err(unavailable)?;
		let tx = db.transaction().await.map_err(unavailable)?;
		state::guard(&tx, service, job).await?;
		tx.execute(
			"UPDATE observed_object SET candidate_state='ignored',last_error=NULL WHERE id=$1 AND observation_generation=$2",
			&[&observed.id, &job.epoch],
		)
		.await
		.map_err(unavailable)?;
		return crate::state::commit(tx).await.map_err(unavailable);
	};
	let target_revision: Uuid = target.get(0);
	let wire: String = target.get(1);
	use sha2::{Digest, Sha256};
	let lease = crate::objects::state::prepare_kind(
		service,
		job.bucket,
		std::str::from_utf8(&observed.key).map_err(unavailable)?,
		Sha256::digest(observed.id.as_bytes()).into(),
		crate::state::types::OperationKind::DeleteVersion,
	)
	.await?;
	let result=async {
		let mut db=service.pools.background.get().await.map_err(unavailable)?;
		let tx=db.transaction().await.map_err(unavailable)?;
		state::guard(&tx,service,job).await?;
		crate::state::operations::lock_lease(&tx,&lease).await.map_err(unavailable)?;
		if super::apply::own_pending(&*tx,job.bucket,&observed.key,Some(lease.operation)).await? {return Err(s3s::s3_error!(OperationAborted));}
		tx.execute("UPDATE operation SET policy_context=policy_context||jsonb_build_object('targetRevision',$2::text,'wireVersion',$3::text,'observationId',$4::text,'timeOrigin','observed') WHERE id=$1 AND state='prepared'",&[&lease.operation,&target_revision.to_string(),&wire,&observed.id.to_string()]).await.map_err(unavailable)?;
		let revision=crate::state::version_deletion::commit_observed(&tx,&lease,job.source,service.site).await.map_err(unavailable)?;
		tx.execute("UPDATE observed_object SET candidate_state='accepted',mapped_revision=$2,last_error=NULL WHERE id=$1 AND observation_generation=$3",&[&observed.id,&revision,&job.epoch]).await.map_err(unavailable)?;
		tx.execute("UPDATE observation_checkpoint SET changes_confirmed=changes_confirmed+1 WHERE source_id=$1",&[&job.source]).await.map_err(unavailable)?;
		tx.execute("UPDATE repair_job SET work_origin='external_accepted',observation_binding=$2,observation_epoch=$3 WHERE revision_id=$1",&[&revision,&job.binding,&job.epoch]).await.map_err(unavailable)?;
		let payload=serde_json::to_vec(&serde_json::json!({"schemaVersion":1,"operationId":lease.operation,"revisionId":revision,"observationId":observed.id,"targetRevision":target_revision})).map_err(unavailable)?;
		crate::state::outbox::insert(&tx,&crate::state::types::Event{id:Uuid::new_v4(),producer:lease.operation,kind:"ObjectVersionDeleted",payload:&payload}).await.map_err(unavailable)?;
		crate::state::commit(tx).await.map_err(unavailable)
	}.await;
	if result.is_err() {
		let _ = crate::objects::state::failed(service, &lease).await;
	}
	result
}
