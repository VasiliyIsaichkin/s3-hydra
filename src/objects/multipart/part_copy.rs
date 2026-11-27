use super::{
	super::{ObjectService, client_auth::Permission, get, model::unavailable},
	part,
	part_stream::Lifetime,
	state,
};
use s3s::{S3Request, S3Result, dto::*};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

pub async fn copy(service: Arc<ObjectService>, mut req: S3Request<UploadPartCopyInput>, destination: Uuid) -> S3Result<UploadPartCopyOutput> {
	if req.headers.keys().any(|h| {
		h.as_str().contains("server-side-encryption")
			|| matches!(
				h.as_str(),
				"x-amz-request-payer" | "x-amz-expected-bucket-owner" | "x-amz-source-expected-bucket-owner"
			)
	}) {
		return Err(s3s::s3_error!(NotImplemented));
	}
	let CopySource::Bucket { bucket, key, version_id } = &req.input.copy_source else {
		return Err(s3s::s3_error!(NotImplemented));
	};
	let source = crate::s3::auth::bucket(&service.pools.foreground, bucket).await?;
	let permission = if version_id.is_some() { "get_version" } else { "get_object" };
	let auth = req
		.extensions
		.get_mut::<super::super::client_auth::Authorization>()
		.ok_or_else(|| s3s::s3_error!(AccessDenied))?;
	auth.checks.push(Permission {
		bucket: source,
		operation: permission.into(),
	});
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::lock(&tx, auth, destination, &req.input.key, &req.input.upload_id, "multipart_write").await?;
	drop(tx);
	drop(db);
	let range = req.input.copy_source_range.as_deref().map(closed_range).transpose()?;
	let plan = match version_id.as_deref() {
		Some(version) => super::super::versions::plan(&service, source, key, version, range).await,
		None => get::plan(&service, source, key, range).await,
	}
	.map_err(|e| {
		if version_id.is_some() && e.code() == &s3s::S3ErrorCode::MethodNotAllowed {
			s3s::s3_error!(InvalidRequest)
		} else {
			e
		}
	})?;
	if plan.ranged && plan.size <= 5 * 1048576 {
		return Err(s3s::s3_error!(InvalidRequest));
	}
	if let Some(value) = req.input.copy_source_range.as_deref() {
		let (_, last) = value
			.trim_start_matches("bytes=")
			.split_once('-')
			.ok_or_else(|| s3s::s3_error!(InvalidArgument))?;
		if last.parse::<u64>().map_err(|_| s3s::s3_error!(InvalidArgument))? >= plan.size as u64 {
			return Err(s3s::s3_error!(InvalidRange));
		}
	}
	let length = (plan.end - plan.start) as i64;
	if length > 5368709120 {
		return Err(s3s::s3_error!(EntityTooLarge));
	}
	get::conditions(
		&plan,
		req.input.copy_source_if_match.as_ref(),
		req.input.copy_source_if_none_match.as_ref(),
		req.input.copy_source_if_modified_since.as_ref(),
		req.input.copy_source_if_unmodified_since.as_ref(),
	)
	.map_err(|e| {
		if e.code() == &s3s::S3ErrorCode::NotModified {
			s3s::s3_error!(PreconditionFailed)
		} else {
			e
		}
	})?;
	let sources = service.registry.sources(&service, destination).await?;
	let write_budget = super::super::fanout_stream::budget(sources.len(), service.queue_chunks, service.chunk_bytes).ok_or_else(|| s3s::s3_error!(SlowDown))?;
	let total = write_budget
		.checked_add(2 * 1048576)
		.filter(|b| *b <= service.memory_bytes)
		.ok_or_else(|| s3s::s3_error!(SlowDown))?;
	let mut slots = service.requests.clone().try_acquire_many_owned(2).map_err(|_| s3s::s3_error!(SlowDown))?;
	let mut credits = tokio::time::timeout(Duration::from_secs(10), service.memory.clone().acquire_many_owned(total as u32))
		.await
		.map_err(|_| s3s::s3_error!(SlowDown))?
		.map_err(unavailable)?;
	let read_credits = credits.split(2 * 1048576).expect("reserved read credits");
	let read_slot = slots.split(1).expect("reserved read slot");
	let life = Arc::new(Lifetime {
		_credits: credits,
		_slot: slots,
	});
	// Permissions are rechecked at Part claim, dispatch and acceptance as well.
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::principal(&tx, &state::authorization(&req)?, destination, "multipart_write").await?;
	drop(tx);
	drop(db);
	let body = get::open_reserved(service.clone(), &plan, read_credits, read_slot).await?;
	let source_version = plan.version_id.clone();
	// Copy's signed empty HTTP body is not the internally read source payload.
	for name in ["x-amz-content-sha256", "x-amz-trailer", "x-amz-decoded-content-length", "content-md5"] {
		req.headers.remove(name);
	}
	req.trailing_headers = None;
	let request = req.map_input(|input| UploadPartInput {
		bucket: input.bucket,
		key: input.key,
		upload_id: input.upload_id,
		part_number: input.part_number,
		content_length: Some(length),
		body,
		..Default::default()
	});
	let uploaded = part::upload_reserved(service, request, destination, Some(life)).await?;
	let mut result = CopyPartResult {
		e_tag: uploaded.e_tag.clone(),
		last_modified: Some(state::timestamp(time::OffsetDateTime::now_utc().unix_timestamp())?),
		..Default::default()
	};
	use super::super::checksum::{Contract, Fields, Value};
	for (algorithm, value) in uploaded.values() {
		if let Some(value) = value {
			result.set_checksum(&Value {
				contract: Contract::parse(algorithm.name(), None)?,
				value: value.into(),
			});
		}
	}
	Ok(UploadPartCopyOutput {
		copy_source_version_id: source_version,
		copy_part_result: Some(result),
		..Default::default()
	})
}

fn closed_range(value: &str) -> S3Result<Range> {
	let pair = value
		.strip_prefix("bytes=")
		.and_then(|s| s.split_once('-'))
		.ok_or_else(|| s3s::s3_error!(InvalidArgument))?;
	if pair.0.is_empty() || pair.1.is_empty() || !pair.0.bytes().chain(pair.1.bytes()).all(|b| b.is_ascii_digit()) {
		return Err(s3s::s3_error!(InvalidArgument));
	}
	let first = pair.0.parse::<u64>().map_err(|_| s3s::s3_error!(InvalidArgument))?;
	let last = pair.1.parse::<u64>().map_err(|_| s3s::s3_error!(InvalidArgument))?;
	if first > last {
		return Err(s3s::s3_error!(InvalidArgument));
	}
	Range::parse(value).map_err(|_| s3s::s3_error!(InvalidArgument))
}
