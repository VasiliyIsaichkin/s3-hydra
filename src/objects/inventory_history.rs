use super::{ObjectService, inventory::Job, model::unavailable, registry::Source};
use s3s::S3Result;
use std::sync::Arc;
use uuid::Uuid;

struct Entry {
	key: String,
	version: String,
	kind: &'static str,
	modified: f64,
	latest: bool,
}

pub async fn page(service: &Arc<ObjectService>, job: &Job, source: &Source) -> S3Result<(bool, i64)> {
	super::capabilities::history_for_write(service, job.bucket).await?;
	let scan = service
		.pools
		.background
		.get()
		.await
		.map_err(unavailable)?
		.query_one(
			"SELECT scan_complete,version_key_marker,version_id_marker FROM inventory_job WHERE binding_id=$1",
			&[&job.binding],
		)
		.await
		.map_err(unavailable)?;
	if !scan.get::<_, bool>(0) {
		let key_marker: Option<String> = scan.get(1);
		let version_marker: Option<String> = scan.get(2);
		let listing = source
			.native
			.client
			.list_object_versions()
			.bucket(&source.native.descriptor.bucket)
			.max_keys(32)
			.set_key_marker(key_marker.clone())
			.set_version_id_marker(version_marker.clone())
			.send()
			.await
			.map_err(unavailable)?;
		let more = listing.is_truncated() == Some(true);
		let next_key = listing.next_key_marker().map(str::to_owned);
		let next_version = listing.next_version_id_marker().map(str::to_owned);
		if more && (next_key.is_none() || (key_marker == next_key && version_marker == next_version)) {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		let mut entries = Vec::new();
		for version in listing.versions() {
			entries.push(Entry {
				key: version.key().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.to_owned(),
				version: version.version_id().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.to_owned(),
				kind: "put",
				modified: version.last_modified().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.as_secs_f64(),
				latest: version.is_latest() == Some(true),
			});
		}
		for marker in listing.delete_markers() {
			entries.push(Entry {
				key: marker.key().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.to_owned(),
				version: marker.version_id().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.to_owned(),
				kind: "delete",
				modified: marker.last_modified().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.as_secs_f64(),
				latest: marker.is_latest() == Some(true),
			});
		}
		let mut db = service.pools.background.get().await.map_err(unavailable)?;
		let tx = db.transaction().await.map_err(unavailable)?;
		let mut ordinal: i64 = tx
			.query_opt(
				"SELECT history_ordinal FROM inventory_job WHERE binding_id=$1 AND lease_owner=$2 AND lease_token=$3 AND lease_until>clock_timestamp() FOR UPDATE",
				&[&job.binding, &service.instance, &job.token],
			)
			.await
			.map_err(unavailable)?
			.ok_or_else(|| s3s::s3_error!(OperationAborted))?
			.get(0);
		for entry in entries {
			if !job.history && !entry.latest {
				continue;
			}
			crate::state::types::ObjectKey::new(entry.key.as_bytes().to_vec()).map_err(unavailable)?;
			if entry.version.is_empty() {
				return Err(s3s::s3_error!(ServiceUnavailable));
			}
			ordinal = ordinal.checked_add(1).ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
			tx.execute(
				r#"INSERT INTO inventory_history_item(id,binding_id,key_bytes,native_version_id,kind,native_modified,native_latest,scan_ordinal)
			 SELECT $1,$2,$3,$4,$5,to_timestamp($6::double precision),$7,$8 WHERE NOT EXISTS(
			 SELECT 1 FROM inventory_history_item WHERE binding_id=$2 AND key_bytes=$3 AND native_version_id=$4)"#,
				&[
					&Uuid::new_v4(),
					&job.binding,
					&entry.key.as_bytes(),
					&entry.version,
					&entry.kind,
					&entry.modified,
					&entry.latest,
					&ordinal,
				],
			)
			.await
			.map_err(unavailable)?;
		}
		tx.execute("UPDATE inventory_job SET scan_complete=$4,version_key_marker=$5,version_id_marker=$6,history_ordinal=$7 WHERE binding_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.binding,&service.instance,&job.token,&!more,&next_key,&next_version,&ordinal]).await.map_err(unavailable)?;
		crate::state::commit(tx).await.map_err(unavailable)?;
		if more {
			return Ok((false, 0));
		}
	}
	let pending:bool=service.pools.background.get().await.map_err(unavailable)?.query_one(
		"SELECT EXISTS(SELECT 1 FROM bucket_source b LEFT JOIN inventory_job j ON j.binding_id=b.id WHERE b.bucket_id=$1 AND b.desired_enabled AND (j.binding_id IS NULL OR NOT j.scan_complete))",
		&[&job.bucket],
	).await.map_err(unavailable)?.get(0);
	if pending {
		return Ok((false, 0));
	}
	let rows = service
		.pools
		.background
		.get()
		.await
		.map_err(unavailable)?
		.query(
			r#"WITH ranked AS (
	 SELECT i.*,b.source_id,row_number() OVER(PARTITION BY i.key_bytes ORDER BY i.native_modified,i.native_latest,b.source_id,i.scan_ordinal DESC)
	 -count(*) OVER(PARTITION BY i.key_bytes)-1 AS position
	 FROM inventory_history_item i JOIN bucket_source b ON b.id=i.binding_id JOIN inventory_job j ON j.binding_id=b.id
	 WHERE b.bucket_id=$1 AND b.desired_enabled AND j.scan_complete AND (j.import_history OR i.native_latest)
	 ) SELECT id,key_bytes,native_version_id,kind,extract(epoch FROM native_modified)::double precision,native_latest,position
	 FROM ranked WHERE binding_id=$2 AND revision_id IS NULL ORDER BY key_bytes,position LIMIT 32"#,
			&[&job.bucket, &job.binding],
		)
		.await
		.map_err(unavailable)?;
	let count = rows.len() as i64;
	for row in rows {
		super::inventory_history_apply::item(service, job, source, row).await?;
	}
	let unfinished: bool = service
		.pools
		.background
		.get()
		.await
		.map_err(unavailable)?
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM inventory_history_item WHERE binding_id=$1 AND revision_id IS NULL)",
			&[&job.binding],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	Ok((!unfinished, count))
}
