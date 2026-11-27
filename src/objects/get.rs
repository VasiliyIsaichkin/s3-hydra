use super::{
	ObjectService,
	model::{Properties, unavailable},
};
use s3s::{S3Response, S3Result, dto::*};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Clone)]
pub struct ReadPlan {
	pub revision: Uuid,
	pub version_id: Option<String>,
	pub bucket: Uuid,
	pub key: String,
	pub size: i64,
	pub sha: Vec<u8>,
	pub etag: ETag,
	pub modified: Timestamp,
	pub properties: Properties,
	pub start: u64,
	pub end: u64,
	pub ranged: bool,
	pub(crate) verify_metadata: bool,
}
pub async fn plan(service: &ObjectService, bucket: Uuid, key: &str, range: Option<Range>) -> S3Result<ReadPlan> {
	let db = service.pools.foreground.get().await.map_err(unavailable)?;
	let row = db
		.query_opt(
			r#"SELECT h.state,r.id,r.bytes_count,r.sha256,r.logical_etag,
		     floor(extract(epoch FROM COALESCE(h.selection_modified_at,r.logical_last_modified)))::bigint,r.metadata,
		     CASE WHEN p.effective_versioning IN ('enabled','suspended') THEN v.wire_version_id END
		   FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id
		   LEFT JOIN object_version v ON v.revision_id=r.id AND v.removed_at IS NULL
		   LEFT JOIN bucket_policy p ON p.bucket_id=h.bucket_id
		   WHERE h.bucket_id=$1 AND h.key_bytes=$2"#,
			&[&bucket, &key.as_bytes()],
		)
		.await
		.map_err(unavailable)?;
	let Some(row) = row else {
		let complete: bool = db
			.query_one("SELECT inventory_complete FROM virtual_bucket WHERE id=$1", &[&bucket])
			.await
			.map_err(unavailable)?
			.get(0);
		return Err(if complete {
			s3s::s3_error!(NoSuchKey)
		} else {
			s3s::s3_error!(ServiceUnavailable)
		});
	};
	match row.get::<_, String>(0).as_str() {
		"deleted" => {
			return Err(match row.get::<_, Option<String>>(7) {
				Some(version) => super::versions::marker_error(&version, row.get(5), false)?,
				None => s3s::s3_error!(NoSuchKey),
			});
		}
		"live" => {}
		_ => return Err(s3s::s3_error!(ServiceUnavailable)),
	}
	from_row(row, bucket, key, range)
}

pub(crate) async fn revision(service: &ObjectService, bucket: Uuid, key: &str, revision: Uuid) -> S3Result<ReadPlan> {
	let row = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_opt(
			r#"SELECT 'live'::text,r.id,
	 r.bytes_count,r.sha256,r.logical_etag,floor(extract(epoch FROM r.logical_last_modified))::bigint,r.metadata,
	 CASE WHEN p.effective_versioning IN ('enabled','suspended') THEN v.wire_version_id END
	 FROM object_revision r JOIN bucket_policy p ON p.bucket_id=r.bucket_id
	 LEFT JOIN object_version v ON v.revision_id=r.id AND v.removed_at IS NULL
	 WHERE r.id=$1 AND r.bucket_id=$2 AND r.key_bytes=$3 AND r.kind='put'
	 AND (EXISTS(SELECT 1 FROM object_head h WHERE h.head_revision_id=r.id AND h.state='live')
	 OR v.revision_id IS NOT NULL)"#,
			&[&revision, &bucket, &key.as_bytes()],
		)
		.await
		.map_err(unavailable)?
		.ok_or_else(|| s3s::s3_error!(NoSuchVersion))?;
	from_row(row, bucket, key, None)
}

pub(super) fn from_row(row: tokio_postgres::Row, bucket: Uuid, key: &str, range: Option<Range>) -> S3Result<ReadPlan> {
	let size: i64 = row.get(2);
	let bytes = range
		.map(|r| r.check(size as u64))
		.transpose()
		.map_err(|_| {
			let mut error = s3s::s3_error!(InvalidRange);
			let mut headers = hyper::HeaderMap::new();
			headers.insert("content-range", format!("bytes */{size}").parse().expect("numeric size"));
			error.set_headers(headers);
			error
		})?
		.unwrap_or(0..size as u64);
	Ok(ReadPlan {
		revision: row.get(1),
		version_id: row.get(7),
		bucket,
		key: key.into(),
		size,
		sha: row.get(3),
		etag: ETag::parse_http_header(row.get::<_, String>(4).as_bytes()).map_err(unavailable)?,
		modified: Timestamp::from_unix_seconds(row.get(5)).map_err(unavailable)?,
		properties: serde_json::from_value(row.get(6)).map_err(unavailable)?,
		start: bytes.start,
		end: bytes.end,
		ranged: range.is_some(),
		verify_metadata: true,
	})
}

pub fn conditions(
	plan: &ReadPlan,
	matched: Option<&ETagCondition>,
	none: Option<&ETagCondition>,
	modified: Option<&Timestamp>,
	unmodified: Option<&Timestamp>,
) -> S3Result<()> {
	if matched.is_some_and(|m| !m.matches_strong(&plan.etag)) {
		return Err(s3s::s3_error!(PreconditionFailed));
	}
	if matched.is_none() && unmodified.is_some_and(|d| plan.modified.unix_seconds() > d.unix_seconds()) {
		return Err(s3s::s3_error!(PreconditionFailed));
	}
	if none.is_some_and(|n| n.matches_weak(&plan.etag)) {
		return Err(s3s::s3_error!(NotModified));
	}
	if none.is_none() && modified.is_some_and(|d| plan.modified.unix_seconds() <= d.unix_seconds()) {
		return Err(s3s::s3_error!(NotModified));
	}
	Ok(())
}

pub async fn open(service: Arc<ObjectService>, plan: &ReadPlan, head: bool) -> S3Result<Option<StreamingBlob>> {
	open_inner(service, plan, head, None).await
}
pub(crate) async fn open_reserved(
	service: Arc<ObjectService>,
	plan: &ReadPlan,
	credits: tokio::sync::OwnedSemaphorePermit,
	slot: tokio::sync::OwnedSemaphorePermit,
) -> S3Result<Option<StreamingBlob>> {
	open_inner(service, plan, false, Some((credits, slot))).await
}
async fn open_inner(
	service: Arc<ObjectService>,
	plan: &ReadPlan,
	head: bool,
	reservation: Option<(tokio::sync::OwnedSemaphorePermit, tokio::sync::OwnedSemaphorePermit)>,
) -> S3Result<Option<StreamingBlob>> {
	if plan.version_id.is_some() {
		super::capabilities::require(&service, plan.bucket, "history", "Versioning", "functional_positive_negative").await?;
	}
	let (credits, slot) = match reservation {
		Some((credits, slot)) => (Some(credits), slot),
		None => (None, super::read_admission::acquire(&service.requests, service.read_waiters.as_ref()).await?),
	};
	let sources = service.registry.reads(&service, plan.bucket, plan.ranged).await?;
	let rows = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query(
			r#"WITH candidates AS (
	 SELECT source_id,native_version_id,native_etag,0 AS preference FROM replica_state WHERE revision_id=$1 AND state='verified'
	 UNION ALL
	 SELECT a.source_id,a.native_version_id,a.native_etag,1 FROM native_version_alias a
	 JOIN replica_state r ON r.revision_id=a.revision_id AND r.source_id=a.source_id
	 WHERE a.revision_id=$1 AND a.state='verified' AND r.state='verified'
	 AND a.native_version_id IS DISTINCT FROM r.native_version_id
	 ), ranked AS (SELECT *,row_number() OVER(PARTITION BY source_id ORDER BY preference,native_version_id) AS rank FROM candidates)
	 SELECT source_id,native_version_id,native_etag FROM ranked WHERE rank<=8 ORDER BY source_id,preference,rank LIMIT 256"#,
			&[&plan.revision],
		)
		.await
		.map_err(unavailable)?;
	if !head {
		return super::read_resume::open(service, plan, sources, rows, slot, credits).await.map(Some);
	}
	let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
	for source in sources {
		for mapping in rows.iter().filter(|r| r.get::<_, Uuid>(0) == source.id) {
			let version: Option<String> = mapping.get(1);
			let etag: Option<String> = mapping.get(2);
			if version.is_none() && etag.is_none() {
				continue;
			}
			let request = source
				.native
				.reader()
				.head_object()
				.bucket(&source.native.descriptor.bucket)
				.key(&plan.key)
				.set_version_id(version)
				.set_if_match(etag.clone())
				.send();
			let started = std::time::Instant::now();
			let candidate_deadline = deadline.min(tokio::time::Instant::now() + std::time::Duration::from_secs(5));
			match tokio::time::timeout_at(candidate_deadline, request).await {
				Ok(Ok(r)) if r.content_length() == Some(plan.size) && r.e_tag() == etag.as_deref() => {
					service.registry.success(source.id, started.elapsed());
					return Ok(None);
				}
				Ok(Err(e)) if e.raw_response().is_some_and(|r| matches!(r.status().as_u16(), 404 | 412)) => {}
				_ => break,
			}
			if tokio::time::Instant::now() >= deadline {
				break;
			}
		}
	}
	Err(s3s::s3_error!(ServiceUnavailable))
}

pub fn output(plan: &ReadPlan, body: Option<StreamingBlob>) -> S3Response<GetObjectOutput> {
	S3Response::new(GetObjectOutput {
		version_id: plan.version_id.clone(),
		body,
		content_length: Some((plan.end - plan.start) as i64),
		content_range: plan.ranged.then(|| format!("bytes {}-{}/{}", plan.start, plan.end - 1, plan.size)),
		e_tag: Some(plan.etag.clone()),
		last_modified: Some(plan.modified.clone()),
		metadata: Some(plan.properties.metadata.clone()),
		content_type: plan.properties.content_type.as_deref().map(ContentType::from),
		content_encoding: plan.properties.content_encoding.clone(),
		content_disposition: plan.properties.content_disposition.clone(),
		cache_control: plan.properties.cache_control.clone(),
		accept_ranges: Some("bytes".into()),
		..Default::default()
	})
}
