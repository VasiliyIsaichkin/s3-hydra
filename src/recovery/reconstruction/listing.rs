use super::preview;
use crate::{
	recovery::{operations::Lease, worker::Worker},
	state::{Result, StateError},
};
use uuid::Uuid;
pub(super) struct Entry {
	pub key: Vec<u8>,
	pub version: String,
	pub marker: bool,
	pub latest: bool,
	pub etag: Option<String>,
	pub modified: Option<i64>,
	pub size: i64,
}
pub(super) fn micros(value: &aws_sdk_s3::primitives::DateTime) -> Result<i64> {
	value
		.secs()
		.checked_mul(1_000_000)
		.and_then(|v| v.checked_add(value.subsec_nanos() as i64 / 1000))
		.ok_or(StateError::Peer("S3_RECOVERY_NATIVE_TIME"))
}
fn io<T>(_: T) -> StateError {
	StateError::Peer("S3_RECOVERY_SOURCE_UNAVAILABLE")
}
pub(super) async fn step(worker: &Worker, lease: &Lease) -> Result<bool> {
	let pool = &worker.management.recovery_pool;
	let c = pool.get().await?;
	let row=c.query_opt("SELECT bucket_id,source_id,config_generation,credential_generation,native_mode,phase,cursor,version_cursor,key_cursor FROM hydra.s3_recovery_source WHERE preview_id=$1 AND phase<>'complete' ORDER BY source_id LIMIT 1", &[&lease.id]).await?;
	let Some(row) = row else {
		return Ok(false);
	};
	let bucket: Uuid = row.get(0);
	let id: Uuid = row.get(1);
	let phase: String = row.get(5);
	let cursor: Option<String> = row.get(6);
	let version_cursor: Option<String> = row.get(7);
	let previous: Option<Vec<u8>> = row.get(8);
	drop(c);
	let service = worker.objects.as_ref().ok_or(StateError::Peer("RECOVERY_OBJECT_SERVICE_REQUIRED"))?;
	let source = service.registry.recovery_source(service, bucket, id).await.map_err(io)?;
	if source.config != row.get::<_, i64>(2) || source.credential != row.get::<_, i64>(3) || source.projection != lease.expected_generation {
		return Err(StateError::Peer("S3_RECOVERY_PREVIEW_STALE"));
	}
	preview::rate(worker, id, false).await?;
	if phase == "mode" {
		let read = source
			.native
			.client
			.get_bucket_versioning()
			.bucket(&source.native.descriptor.bucket)
			.send()
			.await
			.map_err(io)?;
		let mode = match read.status().map(|s| s.as_str()) {
			None => "never_enabled",
			Some("Enabled") => "enabled",
			Some("Suspended") => "suspended",
			_ => return Err(StateError::Peer("S3_RECOVERY_NATIVE_MODE_UNKNOWN")),
		};
		let mut c = pool.get().await?;
		let tx = c.transaction().await?;
		preview::lock(&tx, lease).await?;
		preview::check_inputs(&tx, lease.id).await?;
		tx.execute(
			"UPDATE hydra.s3_recovery_source SET native_mode=$3,phase=$4 WHERE preview_id=$1 AND source_id=$2",
			&[&lease.id, &id, &mode, &if mode == "never_enabled" { "objects" } else { "versions" }],
		)
		.await?;
		crate::state::commit(tx).await?;
		return Ok(true);
	}
	let limit = service.observation.page_size.min(128) as i32;
	let mut entries = Vec::new();
	let mut uploads = Vec::new();
	let (more, next, version_next, last) = if phase == "objects" {
		let list = source
			.native
			.client
			.list_objects_v2()
			.bucket(&source.native.descriptor.bucket)
			.max_keys(limit)
			.set_continuation_token(cursor.clone())
			.send()
			.await
			.map_err(io)?;
		let page = crate::objects::observation::page::Page::new(list.contents(), previous.as_deref(), limit as usize).map_err(io)?;
		for v in list.contents() {
			entries.push(Entry {
				key: v.key().ok_or(StateError::Configuration)?.as_bytes().to_vec(),
				version: String::new(),
				marker: false,
				latest: true,
				etag: v.e_tag().map(str::to_owned),
				modified: v.last_modified().map(micros).transpose()?,
				size: v.size().ok_or(StateError::Configuration)?,
			});
		}
		(
			list.is_truncated() == Some(true),
			list.next_continuation_token().map(str::to_owned),
			None,
			page.keys.last().cloned().or(previous),
		)
	} else if phase == "versions" {
		let list = source
			.native
			.client
			.list_object_versions()
			.bucket(&source.native.descriptor.bucket)
			.max_keys(limit)
			.set_key_marker(cursor.clone())
			.set_version_id_marker(version_cursor.clone())
			.send()
			.await
			.map_err(io)?;
		let page = crate::objects::observation::version_page::VersionPage::new(&list, previous.as_deref(), limit as usize).map_err(io)?;
		for v in list.versions() {
			entries.push(Entry {
				key: v.key().ok_or(StateError::Configuration)?.as_bytes().to_vec(),
				version: v.version_id().ok_or(StateError::Configuration)?.into(),
				marker: false,
				latest: v.is_latest() == Some(true),
				etag: v.e_tag().map(str::to_owned),
				modified: v.last_modified().map(micros).transpose()?,
				size: v.size().ok_or(StateError::Configuration)?,
			});
		}
		for v in list.delete_markers() {
			entries.push(Entry {
				key: v.key().ok_or(StateError::Configuration)?.as_bytes().to_vec(),
				version: v.version_id().ok_or(StateError::Configuration)?.into(),
				marker: true,
				latest: v.is_latest() == Some(true),
				etag: None,
				modified: v.last_modified().map(micros).transpose()?,
				size: 0,
			});
		}
		(
			list.is_truncated() == Some(true),
			list.next_key_marker().map(str::to_owned),
			list.next_version_id_marker().map(str::to_owned),
			page.keys.last().cloned().or(previous),
		)
	} else if phase == "mpu" {
		let list = source
			.native
			.client
			.list_multipart_uploads()
			.bucket(&source.native.descriptor.bucket)
			.max_uploads(limit)
			.set_key_marker(cursor.clone())
			.set_upload_id_marker(version_cursor.clone())
			.send()
			.await
			.map_err(io)?;
		if list.uploads().len() > limit as usize {
			return Err(StateError::Peer("S3_RECOVERY_LIST_BOUNDS"));
		}
		for v in list.uploads() {
			let key = v
				.key()
				.filter(|s| !s.is_empty() && s.len() <= 1024)
				.ok_or(StateError::Peer("S3_RECOVERY_MPU_KEY"))?;
			let upload = v
				.upload_id()
				.filter(|s| !s.is_empty() && s.len() <= 2048)
				.ok_or(StateError::Peer("S3_RECOVERY_MPU_ID"))?;
			uploads.push((key.as_bytes().to_vec(), upload.to_owned()));
		}
		(
			list.is_truncated() == Some(true),
			list.next_key_marker().map(str::to_owned),
			list.next_upload_id_marker().map(str::to_owned),
			None,
		)
	} else {
		return Err(StateError::Configuration);
	};
	if more && (next.is_none() || next == cursor && version_next == version_cursor) {
		return Err(StateError::Peer("S3_RECOVERY_CURSOR_INVALID"));
	}
	let next_phase = if more {
		phase.as_str()
	} else if phase == "mpu" {
		"complete"
	} else {
		"mpu"
	};
	let mut c = pool.get().await?;
	let tx = c.transaction().await?;
	preview::lock(&tx, lease).await?;
	preview::check_inputs(&tx, lease.id).await?;
	remember(&tx, lease.id, bucket, id, &entries).await?;
	for (key, upload) in uploads {
		tx.execute(
			"INSERT INTO hydra.s3_recovery_unknown_mpu(preview_id,source_id,key_bytes,native_upload_id) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
			&[&lease.id, &id, &key, &upload],
		)
		.await?;
	}
	tx.execute(
		"UPDATE hydra.s3_recovery_source SET phase=$3,cursor=$4,version_cursor=$5,key_cursor=$6,pages=pages+1 WHERE preview_id=$1 AND source_id=$2",
		&[
			&lease.id,
			&id,
			&next_phase,
			&if more { next } else { None },
			&if more { version_next } else { None },
			&if more { last } else { None },
		],
	)
	.await?;
	crate::state::commit(tx).await?;
	Ok(true)
}
async fn remember(tx: &tokio_postgres::Transaction<'_>, preview: Uuid, bucket: Uuid, source: Uuid, rows: &[Entry]) -> Result<()> {
	if rows.is_empty() {
		return Ok(());
	}
	let keys = rows.iter().map(|r| r.key.clone()).collect::<Vec<_>>();
	let versions = rows.iter().map(|r| r.version.clone()).collect::<Vec<_>>();
	let markers = rows.iter().map(|r| r.marker).collect::<Vec<_>>();
	let latest = rows.iter().map(|r| r.latest).collect::<Vec<_>>();
	let etags = rows.iter().map(|r| r.etag.clone()).collect::<Vec<_>>();
	let times = rows.iter().map(|r| r.modified).collect::<Vec<_>>();
	let sizes = rows.iter().map(|r| r.size).collect::<Vec<_>>();
	tx.execute("INSERT INTO hydra.s3_recovery_candidate(id,preview_id,bucket_id,source_id,key_bytes,native_version,delete_marker,native_latest,native_etag,native_mtime_us,bytes_count) SELECT gen_random_uuid(),$1,$2,$3,k,v,d,l,e,m,n FROM unnest($4::bytea[],$5::text[],$6::boolean[],$7::boolean[],$8::text[],$9::bigint[],$10::bigint[]) AS x(k,v,d,l,e,m,n) ON CONFLICT(preview_id,source_id,key_bytes,native_version) DO UPDATE SET state=CASE WHEN (s3_recovery_candidate.delete_marker,s3_recovery_candidate.native_latest,s3_recovery_candidate.native_etag,s3_recovery_candidate.native_mtime_us,s3_recovery_candidate.bytes_count) IS DISTINCT FROM (excluded.delete_marker,excluded.native_latest,excluded.native_etag,excluded.native_mtime_us,excluded.bytes_count) THEN 'stale' ELSE s3_recovery_candidate.state END", &[&preview,&bucket,&source,&keys,&versions,&markers,&latest,&etags,&times,&sizes]).await?;
	if tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.s3_recovery_candidate WHERE preview_id=$1 AND source_id=$2 AND state='stale')",
			&[&preview, &source],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Peer("S3_RECOVERY_NATIVE_CHANGED"));
	}
	Ok(())
}
