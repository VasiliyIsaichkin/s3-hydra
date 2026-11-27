use super::{
	ObjectService,
	get::{self, ReadPlan},
	model::unavailable,
};
use s3s::{S3Result, dto::Range};
use uuid::Uuid;

/// Missing response header remains unknown unless an exact null selector succeeds.
/// The mutable null version is not an immutable fencing token.
pub(crate) async fn native_identity(
	service: &ObjectService,
	operation: Uuid,
	source: &super::registry::Source,
	key: &str,
	version: Option<String>,
	etag: &str,
	size: i64,
) -> S3Result<Option<String>> {
	if version.is_some() {
		return Ok(version);
	}
	let mode: Option<String> = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one("SELECT policy_context->>'effectiveVersioning' FROM operation WHERE id=$1", &[&operation])
		.await
		.map_err(unavailable)?
		.get(0);
	if mode.as_deref() != Some("suspended") {
		return Ok(None);
	}
	let head = source
		.native
		.client
		.head_object()
		.bucket(&source.native.descriptor.bucket)
		.key(key)
		.version_id("null")
		.if_match(etag)
		.send()
		.await
		.map_err(unavailable)?;
	if head.content_length() != Some(size) || head.e_tag() != Some(etag) || head.version_id().is_some_and(|id| id != "null") {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	Ok(Some("null".to_owned()))
}

pub async fn require_history(service: &ObjectService, bucket: Uuid) -> S3Result<()> {
	super::capabilities::require(service, bucket, "history", "Versioning", "functional_positive_negative").await
}

pub fn marker_error(version: &str, modified: i64, exact: bool) -> S3Result<s3s::S3Error> {
	let mut error = if exact { s3s::s3_error!(MethodNotAllowed) } else { s3s::s3_error!(NoSuchKey) };
	let mut headers = hyper::HeaderMap::new();
	headers.insert("x-amz-delete-marker", "true".parse().expect("static header"));
	headers.insert("x-amz-version-id", version.parse().map_err(unavailable)?);
	if exact {
		let mut date = Vec::new();
		s3s::dto::Timestamp::from_unix_seconds(modified)
			.map_err(unavailable)?
			.format(s3s::dto::TimestampFormat::HttpDate, &mut date)
			.map_err(unavailable)?;
		headers.insert("last-modified", hyper::header::HeaderValue::from_bytes(&date).map_err(unavailable)?);
	}
	error.set_headers(headers);
	Ok(error)
}

pub async fn plan(service: &ObjectService, bucket: Uuid, key: &str, version: &str, range: Option<Range>) -> S3Result<ReadPlan> {
	if version != "null" {
		Uuid::parse_str(version)
			.ok()
			.filter(|id| id.to_string() == version)
			.ok_or_else(|| s3s::s3_error!(NoSuchVersion))?;
		require_history(service, bucket).await?;
	}
	let row = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_opt(
			r#"SELECT 'live'::text,r.id,r.bytes_count,r.sha256,r.logical_etag,
		     floor(extract(epoch FROM r.logical_last_modified))::bigint,r.metadata,
		     CASE WHEN p.effective_versioning IN ('enabled','suspended') THEN v.wire_version_id END,r.kind
		   FROM object_version v JOIN object_revision r ON r.id=v.revision_id
		   JOIN bucket_policy p ON p.bucket_id=v.bucket_id
		   WHERE v.bucket_id=$1 AND v.key_bytes=$2 AND v.wire_version_id=$3 AND v.removed_at IS NULL
		     AND r.kind IN ('put','delete')"#,
			&[&bucket, &key.as_bytes(), &version],
		)
		.await
		.map_err(unavailable)?
		.ok_or_else(|| s3s::s3_error!(NoSuchVersion))?;
	if row.get::<_, String>(8) == "delete" {
		return Err(marker_error(version, row.get(5), true)?);
	}
	get::from_row(row, bucket, key, range)
}
