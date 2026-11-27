use super::{
	ObjectService,
	state::{self, Job},
	unavailable,
};
use crate::objects::{inventory, model::PayloadFacts, registry::Source, state as operations};
use crate::state::types::{Lease, OperationKind};
use deadpool_postgres::Transaction;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

pub(super) async fn pending(service: &Arc<ObjectService>, job: &Job) -> s3s::S3Result<()> {
	let source = service.registry.inventory_source(service, job.bucket, job.source).await?;
	if source.config != job.config || source.credential != job.credential {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let rows=service.pools.background.get().await.map_err(unavailable)?.query("SELECT id,key_bytes,present,native_version_id,delete_marker,extract(epoch FROM native_mtime)::double precision,native_latest,verification_kind FROM observed_object WHERE source_id=$1 AND observation_generation=$2 AND candidate_state='pending' AND next_verify_at<=clock_timestamp() AND ($4::uuid IS NULL OR (key_bytes,COALESCE(native_mtime,'epoch'::timestamptz),id)>($3::bytea,to_timestamp(COALESCE($5::double precision,0)),$4)) ORDER BY key_bytes,COALESCE(native_mtime,'epoch'::timestamptz),id LIMIT 32",&[&job.source,&job.epoch,&job.key,&job.candidate,&job.candidate_mtime]).await.map_err(unavailable)?;
	for row in &rows {
		let id: Uuid = row.get(0);
		let observed = Observed {
			id,
			key: row.get(1),
			present: row.get(2),
			native: row.get(3),
			marker: row.get(4),
			modified: row.get(5),
			latest: row.get(6),
			presence: row.get::<_, String>(7) == "version_presence",
		};
		let result = one(service, job, &source, &observed).await;
		if let Err(error) = result {
			let stage = error.message().filter(|s| s.starts_with("observation_")).unwrap_or("observation_candidate");
			let diagnostic = format!("{}:{stage}", error.code().as_str());
			service
				.pools
				.background
				.get()
				.await
				.map_err(unavailable)?
				.execute(
					"UPDATE observed_object SET last_error=$3,next_verify_at=clock_timestamp()+LEAST(3600,30*power(2,LEAST(verify_attempts,7)))::double precision*interval '1 second',verify_attempts=verify_attempts+1 WHERE id=$1 AND observation_generation=$2 AND candidate_state='pending'",
					&[&id, &job.epoch,&diagnostic],
				)
				.await
				.map_err(unavailable)?;
		}
	}
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	if let Some(row) = rows.last() {
		let key: Vec<u8> = row.get(1);
		tx.execute(
			"UPDATE observation_checkpoint SET key_cursor=$4,candidate_cursor=$5,candidate_mtime=to_timestamp($6::double precision),lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",
			&[&job.source, &service.instance, &job.token, &key,&row.get::<_,Uuid>(0),&row.get::<_,Option<f64>>(5)],
		)
		.await
		.map_err(unavailable)?;
	} else {
		if job.stage == "versions_confirm" {
			tx.execute("UPDATE observation_checkpoint SET stage='versions_audit',key_cursor=NULL,candidate_cursor=NULL,candidate_mtime=NULL,lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token]).await.map_err(unavailable)?;
		} else {
			finish(&tx, service, job).await?;
		}
	}
	crate::state::commit(tx).await.map_err(unavailable)
}

pub(super) async fn finish(tx: &Transaction<'_>, service: &ObjectService, job: &Job) -> s3s::S3Result<()> {
	if !job.observe && super::authority_retry::unfinished(tx, service, job).await? {
		return Ok(());
	}
	tx.execute("UPDATE source_operation SET state='succeeded',report=jsonb_build_object('schemaVersion',1,'scan','complete','baseline',$2::boolean,'replication','independent') WHERE id=(SELECT requested_operation FROM observation_checkpoint WHERE source_id=$1) AND state='running'",&[&job.source,&job.baseline]).await.map_err(unavailable)?;
	tx.execute("UPDATE observation_checkpoint o SET phase='idle',stage='current',baseline=baseline-'pendingPage',baseline_epoch=$4,completed_scan_id=$5,last_success=CASE WHEN $6 THEN last_success ELSE clock_timestamp() END,next_scan_at=CASE WHEN $6 THEN next_scan_at ELSE clock_timestamp()+b.scan_interval_seconds*interval '1 second' END,requested_operation=NULL,cursor=NULL,key_cursor=NULL,last_error=NULL,lease_owner=NULL,lease_until=NULL FROM bucket_source b WHERE o.source_id=$1 AND o.lease_owner=$2 AND o.lease_token=$3 AND b.id=o.binding_id",&[&job.source,&service.instance,&job.token,&job.epoch,&job.scan,&job.recheck]).await.map_err(unavailable)?;
	tx.execute("UPDATE observation_checkpoint o SET next_run_at=LEAST(next_scan_at,COALESCE((SELECT min(next_verify_at) FROM observed_object v WHERE v.source_id=o.source_id AND v.observation_generation=o.mode_epoch AND candidate_state='pending'),next_scan_at)),last_error=CASE WHEN EXISTS(SELECT 1 FROM observed_object v WHERE v.source_id=o.source_id AND v.observation_generation=o.mode_epoch AND candidate_state='pending') THEN 'CandidateVerificationPending' END WHERE source_id=$1",&[&job.source]).await.map_err(unavailable)?;
	Ok(())
}

async fn current<C: tokio_postgres::GenericClient + Sync>(tx: &C, bucket: Uuid, key: &[u8]) -> s3s::S3Result<Option<Uuid>> {
	Ok(tx
		.query_opt("SELECT head_revision_id FROM object_head WHERE bucket_id=$1 AND key_bytes=$2", &[&bucket, &key])
		.await
		.map_err(unavailable)?
		.and_then(|r| r.get(0)))
}

pub(super) async fn own_pending<C: tokio_postgres::GenericClient + Sync>(tx: &C, bucket: Uuid, key: &[u8], ignore: Option<Uuid>) -> s3s::S3Result<bool> {
	Ok(tx
		.query_one(
			r#"SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id
	 WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND (m.request_phase IN ('publish_armed','publish_dispatched','native_completed')
	 OR (m.completion_authorized AND m.request_phase IN ('create_dispatched','staging'))))
	 OR EXISTS(SELECT 1 FROM operation WHERE bucket_id=$1 AND key_bytes=$2 AND id IS DISTINCT FROM $3::uuid AND state IN ('prepared','indeterminate'))
	 OR EXISTS(SELECT 1 FROM multipart_upload WHERE bucket_id=$1 AND key_bytes=$2 AND state NOT IN ('completed','aborted'))"#,
			&[&bucket, &key, &ignore],
		)
		.await
		.map_err(unavailable)?
		.get(0))
}

pub(super) struct Observed {
	pub id: Uuid,
	pub key: Vec<u8>,
	pub present: bool,
	pub native: Option<String>,
	pub marker: bool,
	pub modified: Option<f64>,
	pub latest: bool,
	pub presence: bool,
}

async fn one(service: &Arc<ObjectService>, job: &Job, source: &Source, observed: &Observed) -> s3s::S3Result<()> {
	let id = observed.id;
	let key = observed.key.as_slice();
	let present = observed.present;
	let name = std::str::from_utf8(key).map_err(unavailable)?;
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	if tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM probe_run WHERE source_id=$1 AND $2::bytea=ANY(temporary_keys) AND cleanup_status<>'clean')",
			&[&job.source, &key],
		)
		.await
		.map_err(unavailable)?
		.get::<_, bool>(0)
	{
		tx.execute(
			"UPDATE observed_object SET candidate_state='ignored',last_error=NULL WHERE id=$1 AND observation_generation=$2",
			&[&id, &job.epoch],
		)
		.await
		.map_err(unavailable)?;
		return crate::state::commit(tx).await.map_err(unavailable);
	}
	tx.commit().await.map_err(unavailable)?;
	drop(db);
	if !present && observed.native.is_some() {
		return super::versions::remove(service, job, source, observed).await;
	}
	let db = service.pools.background.get().await.map_err(unavailable)?;
	if own_pending(&**db, job.bucket, key, None).await? {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let before = current(&**db, job.bucket, key).await?;
	if observed.presence {
		drop(db);
		return super::versions::verify_presence(service, job, source, observed).await;
	}
	let known = if let Some(native) = observed.native.as_deref() {
		db.query_opt("SELECT a.revision_id,r.bytes_count,r.sha256,r.metadata FROM native_version_alias a JOIN object_revision r ON r.id=a.revision_id JOIN object_version v ON v.revision_id=r.id AND v.removed_at IS NULL WHERE a.source_id=$1 AND r.bucket_id=$2 AND r.key_bytes=$3 AND a.native_version_id=$4 AND a.state='verified' AND r.kind=$5 LIMIT 1",&[&job.source,&job.bucket,&key,&native,&if observed.marker{"delete"}else{"put"}]).await.map_err(unavailable)?
	} else {
		None
	};
	drop(db);
	let mut cached = None;
	if let Some(known) = known {
		let unchanged = if observed.native.as_deref() == Some("null") && !observed.marker {
			state::rate(service, job, true).await?;
			let facts = inventory::read_selected(source, name, service, Some("null")).await?;
			let same = known.get::<_, Option<i64>>(1) == Some(facts.0.size)
				&& known.get::<_, Option<Vec<u8>>>(2).as_deref() == Some(facts.0.sha256.as_slice())
				&& known.get::<_, Value>(3) == serde_json::to_value(&facts.0.properties).map_err(unavailable)?;
			cached = Some(facts);
			same
		} else {
			true
		};
		if unchanged {
			let mut db = service.pools.background.get().await.map_err(unavailable)?;
			let tx = db.transaction().await.map_err(unavailable)?;
			state::guard(&tx, service, job).await?;
			tx.execute(
				"UPDATE observed_object SET candidate_state='ignored',mapped_revision=$2,last_error=NULL WHERE id=$1 AND observation_generation=$3",
				&[&id, &known.get::<_, Uuid>(0), &job.epoch],
			)
			.await
			.map_err(unavailable)?;
			return crate::state::commit(tx).await.map_err(unavailable);
		}
	}
	if cached.is_none() {
		state::rate(service, job, true).await?;
	}
	let facts = if observed.marker {
		let marker = source
			.native
			.client
			.head_object()
			.bucket(&source.native.descriptor.bucket)
			.key(name)
			.set_version_id(observed.native.clone())
			.send()
			.await;
		if !marker.is_err_and(|e| {
			e.raw_response()
				.is_some_and(|r| r.status().as_u16() == 405 && r.headers().get("x-amz-delete-marker") == Some("true"))
		}) {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		None
	} else if present {
		if let Some(facts) = cached {
			Some(facts)
		} else {
			Some(
				inventory::read_selected(source, name, service, observed.native.as_deref())
					.await
					.map_err(|mut e| {
						e.set_message("observation_read");
						e
					})?,
			)
		}
	} else {
		// GET exposes NoSuchKey versus NoSuchBucket, unlike an empty HEAD404.
		// This point check transfers at most one byte on a conforming source.
		let response = source
			.native
			.client
			.get_object()
			.bucket(&source.native.descriptor.bucket)
			.key(name)
			.range("bytes=0-0")
			.send()
			.await;
		use aws_sdk_s3::error::ProvideErrorMetadata;
		let exists = response.as_ref().is_ok()
			|| response
				.as_ref()
				.is_err_and(|e| e.as_service_error().and_then(|e| e.code()) == Some("InvalidRange"));
		match response {
			Err(ref e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 404) && e.as_service_error().and_then(|e| e.code()) == Some("NoSuchKey") => {
				None
			}
			_ if exists => {
				let mut db = service.pools.background.get().await.map_err(unavailable)?;
				let tx = db.transaction().await.map_err(unavailable)?;
				state::guard(&tx, service, job).await?;
				tx.execute(
					"UPDATE observed_object SET candidate_state='ignored',present=true,last_error=NULL WHERE id=$1 AND observation_generation=$2",
					&[&id, &job.epoch],
				)
				.await
				.map_err(unavailable)?;
				return crate::state::commit(tx).await.map_err(unavailable);
			}
			_ => return Err(s3s::s3_error!(ServiceUnavailable)),
		}
	};
	// Full verification happens before taking the per-Key finalization lease.
	let versioned = crate::objects::capabilities::history_for_write(service, job.bucket).await.map_err(|mut e| {
		e.set_message("observation_history");
		e
	})? != crate::objects::version_mode::Mode::Never;
	let kind = if present && !observed.marker {
		OperationKind::Put
	} else {
		OperationKind::Delete
	};
	let digest = Sha256::digest(serde_json::to_vec(&(job.source, id, job.epoch, present)).map_err(unavailable)?).into();
	let lease = operations::prepare_kind(service, job.bucket, name, digest, kind).await.map_err(|mut e| {
		e.set_message("observation_prepare");
		e
	})?;
	let candidate = Candidate {
		id,
		key,
		before,
		observed,
		versioned,
	};
	let result = commit(service, job, source, &candidate, &lease, facts).await.map_err(|mut e| {
		e.set_message("observation_commit");
		e
	});
	if result.is_err() {
		let _ = operations::failed(service, &lease).await;
	}
	result
}

type Verified = (PayloadFacts, String, Option<String>, f64);
struct Candidate<'a> {
	id: Uuid,
	key: &'a [u8],
	before: Option<Uuid>,
	observed: &'a Observed,
	versioned: bool,
}
async fn commit(service: &ObjectService, job: &Job, source: &Source, candidate: &Candidate<'_>, lease: &Lease, facts: Option<Verified>) -> s3s::S3Result<()> {
	let Candidate {
		id,
		key,
		before,
		observed,
		versioned,
	} = *candidate;
	let live = facts.is_some();
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	crate::state::operations::lock_lease(&tx, lease).await.map_err(unavailable)?;
	if current(&*tx, job.bucket, key).await? != before || own_pending(&*tx, job.bucket, key, Some(lease.operation)).await? {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let locked = tx
		.query_opt(
			"SELECT id FROM observed_object WHERE id=$1 AND observation_generation=$2 AND candidate_state='pending' FOR UPDATE",
			&[&id, &job.epoch],
		)
		.await
		.map_err(unavailable)?;
	if locked.is_none() {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let old=tx.query_opt("SELECT h.state,r.bytes_count,r.sha256,r.metadata,COALESCE(extract(epoch FROM r.logical_last_modified)::double precision,0) FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 FOR UPDATE OF h",&[&job.bucket,&key]).await.map_err(unavailable)?;
	let mut revision = before;
	let mut accepted = false;
	let mut selected = true;
	if let Some((facts, etag, version, modified)) = facts {
		let metadata = serde_json::to_value(&facts.properties).map_err(unavailable)?;
		let equivalent = old.as_ref().is_some_and(|r| {
			r.get::<_, String>(0) == "live"
				&& r.get::<_, Option<i64>>(1) == Some(facts.size)
				&& r.get::<_, Option<Vec<u8>>>(2).as_deref() == Some(facts.sha256.as_slice())
				&& r.get::<_, Value>(3) == metadata
		});
		if equivalent && !versioned {
			let target = before.ok_or_else(|| s3s::s3_error!(OperationAborted))?;
			tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,native_mtime,verified_size,verified_hash,state,last_verified) SELECT id,$2,logical_version_id,$3,$4,to_timestamp($5::double precision),bytes_count,sha256,'verified',clock_timestamp() FROM object_revision WHERE id=$1 ON CONFLICT(revision_id,source_id) DO UPDATE SET native_version_id=excluded.native_version_id,native_etag=excluded.native_etag,native_mtime=excluded.native_mtime,verified_size=excluded.verified_size,verified_hash=excluded.verified_hash,state='verified',last_verified=excluded.last_verified",&[&target,&source.id,&version,&etag,&modified]).await.map_err(unavailable)?;
			crate::state::aliases::record(&tx, target, source.id, version.as_deref(), Some(&etag))
				.await
				.map_err(unavailable)?;
		} else if versioned || old.as_ref().is_none_or(|r| modified >= r.get::<_, f64>(4).floor()) {
			let modified = if versioned { observed.modified.unwrap_or(modified) } else { modified };
			selected = (!versioned || observed.latest) && old.as_ref().is_none_or(|r| modified >= r.get::<_, f64>(4).floor());
			let next = Uuid::new_v4();
			tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,parent_revision_ids,logical_version_id,kind,bytes_count,sha256,logical_etag,logical_last_modified,metadata,origin_source_id,policy_context,logical_order) SELECT $2,bucket_id,key_bytes,key_hash,$3,$4,'put',$5,$6,$7,to_timestamp($8::double precision),$9,$10,policy_context||$11,COALESCE((SELECT max(r.logical_order) FROM object_revision r WHERE r.bucket_id=o.bucket_id AND r.key_bytes=o.key_bytes),0)+1 FROM operation o WHERE id=$1",&[&lease.operation,&next,&before.into_iter().collect::<Vec<_>>(),&Uuid::new_v4(),&facts.size,&facts.sha256,&facts.etag,&modified,&metadata,&source.id,&json!({"observationId":id,"modeEpoch":job.epoch,"timeOrigin":"native","nativeLatest":observed.latest,"logicalVersionClass":if versioned {Some(if observed.native.as_deref().is_some_and(|v|v!="null"){"uuid"}else{"null"})}else{None}})]).await.map_err(unavailable)?;
			crate::state::versions::register(&tx, next).await.map_err(unavailable)?;
			tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,native_mtime,verified_size,verified_hash,state,last_verified) SELECT id,$2,logical_version_id,$3,$4,to_timestamp($5::double precision),bytes_count,sha256,'verified',clock_timestamp() FROM object_revision WHERE id=$1",&[&next,&source.id,&version,&etag,&modified]).await.map_err(unavailable)?;
			crate::state::aliases::record(&tx, next, source.id, version.as_deref(), Some(&etag))
				.await
				.map_err(unavailable)?;
			crate::objects::inventory_merge::queue(&tx, job.bucket, next, source.id).await?;
			revision = Some(next);
			accepted = true;
		}
	} else if versioned || old.as_ref().is_none_or(|r| r.get::<_, String>(0) != "deleted") {
		selected = (!versioned || observed.latest) && old.as_ref().is_none_or(|r| observed.modified.is_none_or(|m| m >= r.get::<_, f64>(4).floor()));
		let next = Uuid::new_v4();
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,parent_revision_ids,logical_version_id,kind,logical_last_modified,origin_source_id,policy_context,logical_order) SELECT $2,bucket_id,key_bytes,key_hash,$3,$4,'delete',COALESCE(to_timestamp($7::double precision),clock_timestamp()),$5,policy_context||$6,COALESCE((SELECT max(r.logical_order) FROM object_revision r WHERE r.bucket_id=o.bucket_id AND r.key_bytes=o.key_bytes),0)+1 FROM operation o WHERE id=$1",&[&lease.operation,&next,&before.into_iter().collect::<Vec<_>>(),&Uuid::new_v4(),&source.id,&json!({"observationId":id,"modeEpoch":job.epoch,"timeOrigin":if observed.marker{"native"}else{"observed"},"nativeLatest":observed.latest,"logicalVersionClass":if versioned {Some(if observed.marker && observed.native.as_deref()!=Some("null"){"uuid"}else{"null"})}else{None}}),&if observed.marker{observed.modified}else{None}]).await.map_err(unavailable)?;
		crate::state::versions::register(&tx, next).await.map_err(unavailable)?;
		let sources: Vec<Uuid> = tx
			.query(
				"SELECT source_id FROM bucket_source WHERE bucket_id=$1 AND desired_enabled AND applied_state IN ('active','initializing')",
				&[&job.bucket],
			)
			.await
			.map_err(unavailable)?
			.iter()
			.map(|r| r.get(0))
			.collect();
		tx.execute(
			"INSERT INTO delete_record(delete_revision,bucket_id,key_bytes,causal_frontier,required_sources,required_sites) VALUES($1,$2,$3,$4,$5,$6)",
			&[&next, &job.bucket, &key, &before.into_iter().collect::<Vec<_>>(), &sources, &vec![service.site]],
		)
		.await
		.map_err(unavailable)?;
		for destination in sources {
			tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,state,last_verified,delete_outcome,native_version_id) SELECT id,$2,logical_version_id,$3,CASE WHEN $4 THEN clock_timestamp() ELSE NULL END,CASE WHEN $4 THEN $5::text END,CASE WHEN $4 THEN $6::text END FROM object_revision WHERE id=$1",&[&next,&destination,&if destination==source.id{"verified"}else{"missing"},&(destination==source.id),&if observed.marker{"marker"}else{"absent"},&observed.native]).await.map_err(unavailable)?;
			if destination != source.id {
				tx.execute("INSERT INTO repair_job(id,revision_id,destination_source_id,kind,work_origin,observation_binding,observation_epoch) VALUES($1,$2,$3,'delete','external_accepted',$4,$5)",&[&Uuid::new_v4(),&next,&destination,&job.binding,&job.epoch]).await.map_err(unavailable)?;
			}
		}
		if observed.marker {
			crate::state::aliases::record(&tx, next, source.id, observed.native.as_deref(), None)
				.await
				.map_err(unavailable)?;
		}
		revision = Some(next);
		accepted = true;
	}
	if accepted {
		let next = revision.ok_or_else(|| s3s::s3_error!(OperationAborted))?;
		if versioned {
			tx.execute("WITH ordered AS (SELECT v.revision_id,row_number() OVER(ORDER BY r.logical_last_modified,COALESCE((r.policy_context->>'nativeLatest')::boolean,false),r.logical_order,r.id) AS position FROM object_version v JOIN object_revision r ON r.id=v.revision_id WHERE v.bucket_id=$1 AND v.key_bytes=$2 AND v.removed_at IS NULL) UPDATE object_version v SET history_order=o.position FROM ordered o WHERE v.revision_id=o.revision_id AND v.history_order IS DISTINCT FROM o.position",&[&job.bucket,&key]).await.map_err(unavailable)?;
		}
		if selected {
			if !versioned || observed.native.as_deref() == Some("null") {
				tx.execute("UPDATE replica_state SET state='stale' WHERE revision_id=$1 AND (native_version_id IS NULL OR native_version_id='null') AND delete_outcome IS DISTINCT FROM 'absent'",&[&before]).await.map_err(unavailable)?;
			}
			tx.execute("INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state,catalog_generation) SELECT bucket_id,key_bytes,key_hash,$2,$3,1 FROM operation WHERE id=$1 ON CONFLICT(bucket_id,key_bytes) DO UPDATE SET head_revision_id=excluded.head_revision_id,state=excluded.state,catalog_generation=object_head.catalog_generation+1",&[&lease.operation,&next,&if live{"live"}else{"deleted"}]).await.map_err(unavailable)?;
		}
		tx.execute(
			"UPDATE repair_job SET work_origin='external_accepted',observation_binding=$2,observation_epoch=$3 WHERE revision_id=$1",
			&[&next, &job.binding, &job.epoch],
		)
		.await
		.map_err(unavailable)?;
		let payload = serde_json::to_vec(
			&json!({"schemaVersion":1,"operationId":lease.operation,"revisionId":next,"originSourceId":source.id,"observationId":id,"modeEpoch":job.epoch}),
		)
		.map_err(unavailable)?;
		crate::state::outbox::insert(
			&tx,
			&crate::state::types::Event {
				id: Uuid::new_v4(),
				producer: lease.operation,
				kind: if live { "ObjectImported" } else { "ObjectDeleted" },
				payload: &payload,
			},
		)
		.await
		.map_err(unavailable)?;
		tx.execute(
			"UPDATE observation_checkpoint SET changes_confirmed=changes_confirmed+1 WHERE source_id=$1",
			&[&job.source],
		)
		.await
		.map_err(unavailable)?;
	}
	tx.execute(
		"UPDATE operation SET state=$2,result_revision_id=$3,record_version=record_version+1,updated_at=clock_timestamp() WHERE id=$1",
		&[&lease.operation, &if accepted { "committed" } else { "converged" }, &revision],
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE observed_object SET candidate_state=$3,mapped_revision=$4,observed_until=clock_timestamp(),last_error=NULL WHERE id=$1 AND observation_generation=$2",
		&[&id, &job.epoch, &if accepted { "accepted" } else { "ignored" }, &revision],
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp(),phase='committed' WHERE operation_id=$1 AND token=$2",
		&[&lease.operation, &lease.token],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}
