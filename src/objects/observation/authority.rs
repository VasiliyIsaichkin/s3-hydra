use super::{
	ObjectService,
	state::{self, Job},
	unavailable,
};
use crate::objects::{model::Properties, registry::Source};
use aws_sdk_s3::error::ProvideErrorMetadata;
use std::sync::Arc;
use uuid::Uuid;

pub(in crate::objects) async fn scope_guard(tx: &deadpool_postgres::Transaction<'_>, scope: Option<(Uuid, i64)>) -> s3s::S3Result<bool> {
	let Some((binding, epoch)) = scope else {
		return Ok(true);
	};
	Ok(tx.query_opt("SELECT b.id FROM virtual_bucket v JOIN bucket_source b ON b.bucket_id=v.id WHERE b.id=$1 AND b.mode_epoch=$2 AND NOT b.observe_external AND b.desired_enabled AND NOT v.deleted FOR SHARE OF v,b",&[&binding,&epoch]).await.map_err(unavailable)?.is_some())
}

pub(in crate::objects) async fn attempt_guard(tx: &deadpool_postgres::Transaction<'_>, attempt: Uuid) -> s3s::S3Result<bool> {
	let row = tx
		.query_one("SELECT observation_binding,observation_epoch FROM mutation_attempt WHERE id=$1", &[&attempt])
		.await
		.map_err(unavailable)?;
	let scope = row.get::<_, Option<Uuid>>(0).zip(row.get::<_, Option<i64>>(1));
	if scope_guard(tx, scope).await? {
		return Ok(true);
	}
	tx.execute("UPDATE mutation_attempt SET request_phase=CASE WHEN native_upload_id IS NULL THEN 'rejected' ELSE 'abort_dispatched' END,completion_authorized=false,worker_lease_until=clock_timestamp(),verification_state=CASE WHEN native_upload_id IS NULL THEN 'terminal_error' ELSE 'cleanup_pending' END,native_result=COALESCE(native_result,'{}')||'{\"error\":\"ObservationModeChanged\"}'::jsonb,updated_at=clock_timestamp() WHERE id=$1 AND request_phase IN ('prepared','staging','publish_armed')",&[&attempt]).await.map_err(unavailable)?;
	Ok(false)
}

/// OFF walks Hydra's catalogue, never the unknown native namespace.
pub(super) async fn page(service: &Arc<ObjectService>, job: &Job) -> s3s::S3Result<()> {
	let source = service.registry.inventory_source(service, job.bucket, job.source).await?;
	if source.config != job.config || source.credential != job.credential {
		return Err(s3s::s3_error!(OperationAborted));
	}
	if job.stage == "authority_retry" {
		return super::authority_retry::pending(service, job, &source).await;
	}
	let rows=service.pools.background.get().await.map_err(unavailable)?.query(
		"SELECT h.key_bytes,h.head_revision_id,h.state,r.bytes_count,r.metadata,p.native_etag,p.native_version_id,r.sha256,p.state FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id LEFT JOIN replica_state p ON p.revision_id=r.id AND p.source_id=$1 WHERE h.bucket_id=$2 AND h.state IN ('live','deleted','payload_lost') AND ($3::bytea IS NULL OR h.key_bytes>$3) ORDER BY h.key_bytes LIMIT 32",
		&[&job.source,&job.bucket,&job.key]).await.map_err(unavailable)?;
	let mut failed = Vec::new();
	for row in &rows {
		if one(service, job, &source, row).await.is_err() {
			failed.push(row.get::<_, Vec<u8>>(0));
		}
	}
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	super::authority_retry::remember(&tx, job, &failed).await?;
	if rows.len() == 32 {
		let key: Vec<u8> = rows.last().expect("nonempty page").get(0);
		tx.execute("UPDATE observation_checkpoint SET key_cursor=$4,pages=pages+1,objects_listed=objects_listed+$5,lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token,&key,&(rows.len() as i64)]).await.map_err(unavailable)?;
	} else {
		super::apply::finish(&tx, service, job).await?;
	}
	if !failed.is_empty() {
		tx.execute(
			"UPDATE observation_checkpoint SET last_error='AuthoritativeVerificationUnavailable' WHERE source_id=$1",
			&[&job.source],
		)
		.await
		.map_err(unavailable)?;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}

pub(super) async fn one(service: &ObjectService, job: &Job, source: &Source, row: &tokio_postgres::Row) -> s3s::S3Result<()> {
	let key: Vec<u8> = row.get(0);
	let revision: Uuid = row.get(1);
	let deleted = row.get::<_, String>(2) == "deleted";
	state::rate(service, job, true).await?;
	let head = source
		.native
		.client
		.head_object()
		.bucket(&source.native.descriptor.bucket)
		.key(std::str::from_utf8(&key).map_err(unavailable)?)
		.send()
		.await;
	let (exists, matched) = match head {
		Ok(_) if deleted => (true, false),
		Ok(head) => {
			let expected: Properties = serde_json::from_value(row.get(4)).map_err(unavailable)?;
			let etag: Option<String> = row.get(5);
			let version: Option<String> = row.get(6);
			let matched = !deleted
				&& etag.as_deref() == head.e_tag()
				&& row.get::<_, Option<i64>>(3) == head.content_length()
				&& version.as_deref().filter(|v| *v != "null") == head.version_id().filter(|v| *v != "null")
				&& expected.metadata == head.metadata().cloned().unwrap_or_default()
				&& expected.content_type.as_deref().unwrap_or("application/octet-stream") == head.content_type().unwrap_or("application/octet-stream")
				&& expected.content_encoding.as_deref() == head.content_encoding()
				&& expected.content_disposition.as_deref() == head.content_disposition()
				&& expected.cache_control.as_deref() == head.cache_control();
			(true, matched)
		}
		Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 404) => {
			// HEAD404 alone cannot distinguish a missing bucket or denied selector.
			state::rate(service, job, true).await?;
			let point = source
				.native
				.client
				.get_object()
				.bucket(&source.native.descriptor.bucket)
				.key(std::str::from_utf8(&key).map_err(unavailable)?)
				.range("bytes=0-0")
				.send()
				.await;
			match point {
				Err(e) if e.code() == Some("NoSuchKey") => (false, deleted),
				_ => return Err(s3s::s3_error!(ServiceUnavailable)),
			}
		}
		Err(_) => return Err(s3s::s3_error!(ServiceUnavailable)),
	};
	if matched && (deleted || (row.get::<_, String>(2) == "live" && row.get::<_, Option<String>>(8).as_deref() == Some("verified"))) {
		return Ok(());
	}
	let immutable = row.get::<_, Option<String>>(6).is_some_and(|v| v != "null");
	let mut surviving = None;
	if immutable && !deleted {
		let versions=service.pools.background.get().await.map_err(unavailable)?.query("SELECT native_version_id,native_etag FROM native_version_alias WHERE revision_id=$1 AND source_id=$2 AND state='verified' UNION SELECT native_version_id,native_etag FROM replica_state WHERE revision_id=$1 AND source_id=$2 AND native_version_id IS NOT NULL LIMIT 1001", &[&revision,&source.id]).await.map_err(unavailable)?;
		if versions.len() > 1000 {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		for version in versions {
			let id: String = version.get(0);
			state::rate(service, job, true).await?;
			let point = source
				.native
				.client
				.get_object()
				.bucket(&source.native.descriptor.bucket)
				.key(std::str::from_utf8(&key).map_err(unavailable)?)
				.version_id(&id)
				.range("bytes=0-0")
				.send()
				.await;
			match point {
				Ok(_) => {
					surviving = Some((id, version.get::<_, Option<String>>(1)));
					break;
				}
				Err(e) if e.code() == Some("InvalidRange") && row.get::<_, Option<i64>>(3) == Some(0) => {
					surviving = Some((id, version.get(1)));
					break;
				}
				Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 404) && matches!(e.code(), Some("NoSuchVersion" | "NoSuchKey")) => {}
				Err(_) => return Err(s3s::s3_error!(ServiceUnavailable)),
			}
		}
	}
	let recovered = if exists && !deleted && surviving.is_none() {
		let facts = crate::objects::inventory::read(source, std::str::from_utf8(&key).map_err(unavailable)?, service).await?;
		if Some(facts.0.size) == row.get::<_, Option<i64>>(3) && Some(&facts.0.sha256) == row.get::<_, Option<Vec<u8>>>(7).as_ref() {
			Some(facts)
		} else {
			None
		}
	} else {
		None
	};
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	let current = tx
		.query_opt(
			"SELECT h.head_revision_id FROM object_head h WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND h.head_revision_id=$3 FOR UPDATE",
			&[&job.bucket, &key, &revision],
		)
		.await
		.map_err(unavailable)?;
	if current.is_none() || super::apply::own_pending(&*tx, job.bucket, &key, None).await? {
		return Err(s3s::s3_error!(OperationAborted));
	}
	if !deleted {
		tx.execute(
			"UPDATE replica_state SET state=$3 WHERE revision_id=$1 AND source_id=$2",
			&[
				&revision,
				&source.id,
				&if recovered.is_some() || surviving.is_some() {
					"verified"
				} else if exists {
					"stale"
				} else {
					"missing"
				},
			],
		)
		.await
		.map_err(unavailable)?;
		if let Some((version, etag)) = surviving {
			tx.execute(
				"UPDATE replica_state SET native_version_id=$3,native_etag=$4,last_verified=clock_timestamp() WHERE revision_id=$1 AND source_id=$2",
				&[&revision, &source.id, &version, &etag],
			)
			.await
			.map_err(unavailable)?;
		}
		if let Some((_, etag, version, _)) = recovered {
			tx.execute(
				"UPDATE replica_state SET native_etag=$3,native_version_id=$4,last_verified=clock_timestamp() WHERE revision_id=$1 AND source_id=$2",
				&[&revision, &source.id, &etag, &version],
			)
			.await
			.map_err(unavailable)?;
			crate::state::aliases::record(&tx, revision, source.id, version.as_deref(), Some(&etag))
				.await
				.map_err(unavailable)?;
			tx.execute(
				"UPDATE object_head SET state='live' WHERE head_revision_id=$1 AND state='payload_lost'",
				&[&revision],
			)
			.await
			.map_err(unavailable)?;
		}
	}
	let kind = if deleted {
		"delete"
	} else if immutable {
		"select_current"
	} else {
		"repair"
	};
	tx.execute("INSERT INTO repair_job(id,revision_id,destination_source_id,kind,work_origin,observation_binding,observation_epoch) VALUES($1,$2,$3,$4,'authoritative_restore',$5,$6) ON CONFLICT(revision_id,destination_source_id,kind) DO UPDATE SET state='ready',next_attempt_at=clock_timestamp(),blocked_reason=NULL,work_origin='authoritative_restore',observation_binding=excluded.observation_binding,observation_epoch=excluded.observation_epoch WHERE repair_job.state IN ('complete','blocked')",&[&Uuid::new_v4(),&revision,&source.id,&kind,&job.binding,&job.epoch]).await.map_err(unavailable)?;
	if !deleted {
		tx.execute("UPDATE object_head SET state='live' WHERE head_revision_id=$1 AND state='payload_lost' AND EXISTS(SELECT 1 FROM replica_state WHERE revision_id=$1 AND state='verified')", &[&revision]).await.map_err(unavailable)?;
		tx.execute("UPDATE object_head h SET state='payload_lost' WHERE h.head_revision_id=$1 AND NOT EXISTS(SELECT 1 FROM replica_state p WHERE p.revision_id=$1 AND p.state IN ('verified','indeterminate'))",&[&revision]).await.map_err(unavailable)?;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}
