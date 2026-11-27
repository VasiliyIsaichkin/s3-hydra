use super::{ObjectService, get, model::MutationReceipt, put};
use s3s::{S3Request, S3Result, dto::*};
use std::sync::Arc;
use uuid::Uuid;

pub struct CopyReceipt {
	pub mutation: MutationReceipt,
	pub source_version_id: Option<String>,
}

#[derive(Clone)]
pub(super) struct ReadReserved;

pub async fn copy(service: Arc<ObjectService>, mut req: S3Request<CopyObjectInput>, destination: Uuid) -> S3Result<CopyReceipt> {
	let CopySource::Bucket { bucket, key, version_id } = &req.input.copy_source else {
		return Err(s3s::s3_error!(NotImplemented));
	};
	if req.headers.keys().any(|h| h.as_str().starts_with("x-amz-copy-source-server-side-encryption")) {
		return Err(s3s::s3_error!(NotImplemented));
	}
	let source = crate::s3::auth::bucket(&service.pools.foreground, bucket).await?;
	let access = &req.credentials.as_ref().ok_or_else(|| s3s::s3_error!(AccessDenied))?.access_key;
	let permission = if version_id.is_some() { "get_version" } else { "get_object" };
	crate::management::keys::authorize_with_pool(&service.management, &service.pools.foreground, access, source, permission)
		.await
		.map_err(crate::s3::auth::error)?;
	req.extensions
		.get_mut::<super::client_auth::Authorization>()
		.ok_or_else(|| s3s::s3_error!(AccessDenied))?
		.checks
		.push(super::client_auth::Permission {
			bucket: source,
			operation: permission.to_owned(),
		});
	let plan = match version_id.as_deref() {
		Some(version) => super::versions::plan(&service, source, key, version, None).await?,
		None => get::plan(&service, source, key, None).await?,
	};
	let source_version_id = plan.version_id.clone();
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
	let body = get::open(service.clone(), &plan, false).await?;
	let mut request = req.map_input(|input| {
		let replacing = input.metadata_directive.as_ref().is_some_and(|d| d.as_str() == "REPLACE");
		PutObjectInput {
			bucket: input.bucket,
			key: input.key,
			body,
			content_length: Some(plan.size),
			if_match: input.if_match,
			if_none_match: input.if_none_match,
			content_type: if replacing {
				input.content_type
			} else {
				plan.properties.content_type.as_deref().map(ContentType::from)
			},
			content_encoding: if replacing {
				input.content_encoding
			} else {
				plan.properties.content_encoding
			},
			content_disposition: if replacing {
				input.content_disposition
			} else {
				plan.properties.content_disposition
			},
			cache_control: if replacing { input.cache_control } else { plan.properties.cache_control },
			metadata: if replacing { input.metadata } else { Some(plan.properties.metadata) },
			..Default::default()
		}
	});
	request.extensions.insert(ReadReserved);
	Ok(CopyReceipt {
		mutation: put::put(service, request, destination).await?,
		source_version_id,
	})
}
