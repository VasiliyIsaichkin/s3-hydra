use s3s::{S3Request, S3Response, S3Result, dto::*};
use std::sync::Arc;

pub struct Backend(pub Arc<crate::objects::ObjectService>);

#[async_trait::async_trait]
impl s3s::S3 for Backend {
	async fn upload_part_copy(&self, req: S3Request<UploadPartCopyInput>) -> S3Result<S3Response<UploadPartCopyOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		Ok(S3Response::new(crate::objects::multipart::copy(self.0.clone(), req, bucket).await?))
	}
	async fn complete_multipart_upload(&self, req: S3Request<CompleteMultipartUploadInput>) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		Ok(S3Response::new(crate::objects::multipart::complete(self.0.clone(), req, bucket).await?))
	}
	async fn upload_part(&self, req: S3Request<UploadPartInput>) -> S3Result<S3Response<UploadPartOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		Ok(S3Response::new(crate::objects::multipart::upload(self.0.clone(), req, bucket).await?))
	}
	async fn create_multipart_upload(&self, req: S3Request<CreateMultipartUploadInput>) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		Ok(S3Response::new(crate::objects::multipart::create(self.0.clone(), req, bucket).await?))
	}
	async fn list_parts(&self, req: S3Request<ListPartsInput>) -> S3Result<S3Response<ListPartsOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		Ok(S3Response::new(crate::objects::multipart::parts(&self.0, req, bucket).await?))
	}
	async fn list_multipart_uploads(&self, req: S3Request<ListMultipartUploadsInput>) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		Ok(S3Response::new(crate::objects::multipart::uploads(&self.0, req, bucket).await?))
	}
	async fn abort_multipart_upload(&self, req: S3Request<AbortMultipartUploadInput>) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		Ok(S3Response::new(crate::objects::multipart::abort(self.0.clone(), req, bucket).await?))
	}
	async fn get_bucket_versioning(&self, req: S3Request<GetBucketVersioningInput>) -> S3Result<S3Response<GetBucketVersioningOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		let mode = crate::objects::version_mode::resolve(&self.0, bucket).await?;
		use crate::objects::version_mode::Mode;
		let status = match mode {
			Mode::Never => None,
			Mode::Enabled => Some(BucketVersioningStatus::from("Enabled".to_owned())),
			Mode::Suspended => Some(BucketVersioningStatus::from("Suspended".to_owned())),
		};
		Ok(S3Response::new(GetBucketVersioningOutput { status, ..Default::default() }))
	}
	async fn list_object_versions(&self, req: S3Request<ListObjectVersionsInput>) -> S3Result<S3Response<ListObjectVersionsOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		Ok(S3Response::new(super::version_listing::list(&self.0, bucket, req.input).await?))
	}
	async fn copy_object(&self, req: S3Request<CopyObjectInput>) -> S3Result<S3Response<CopyObjectOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		let copied = crate::objects::copy::copy(self.0.clone(), req, bucket).await?;
		let receipt = copied.mutation;
		Ok(S3Response::new(CopyObjectOutput {
			copy_source_version_id: copied.source_version_id,
			version_id: receipt.version_id,
			copy_object_result: Some(CopyObjectResult {
				e_tag: Some(ETag::Strong(receipt.etag.trim_matches('"').into())),
				last_modified: Some(receipt.modified),
				..Default::default()
			}),
			..Default::default()
		}))
	}
	async fn delete_object(&self, req: S3Request<DeleteObjectInput>) -> S3Result<S3Response<DeleteObjectOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		let authorization = req
			.extensions
			.get::<crate::objects::client_auth::Authorization>()
			.cloned()
			.ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		Ok(S3Response::new(
			crate::objects::delete::delete(self.0.clone(), bucket, req.input, Some(authorization)).await?,
		))
	}
	async fn delete_objects(&self, req: S3Request<DeleteObjectsInput>) -> S3Result<S3Response<DeleteObjectsOutput>> {
		Ok(S3Response::new(crate::objects::delete::batch(self.0.clone(), req).await?))
	}
	async fn list_objects_v2(&self, req: S3Request<ListObjectsV2Input>) -> S3Result<S3Response<ListObjectsV2Output>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		Ok(S3Response::new(super::listing::list(&self.0, bucket, req.input).await?))
	}
	async fn list_objects(&self, req: S3Request<ListObjectsInput>) -> S3Result<S3Response<ListObjectsOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		let result = super::listing::list(
			&self.0,
			bucket,
			ListObjectsV2Input {
				bucket: req.input.bucket,
				delimiter: req.input.delimiter,
				encoding_type: req.input.encoding_type,
				max_keys: req.input.max_keys,
				prefix: req.input.prefix,
				start_after: req.input.marker.clone(),
				..Default::default()
			},
		)
		.await?;
		let marker = result
			.contents
			.as_ref()
			.and_then(|v| v.last())
			.and_then(|v| v.key.clone())
			.into_iter()
			.chain(result.common_prefixes.as_ref().and_then(|v| v.last()).and_then(|v| v.prefix.clone()))
			.max();
		Ok(S3Response::new(ListObjectsOutput {
			name: result.name,
			prefix: result.prefix,
			delimiter: result.delimiter,
			encoding_type: result.encoding_type,
			max_keys: result.max_keys,
			is_truncated: result.is_truncated,
			contents: result.contents,
			common_prefixes: result.common_prefixes,
			marker: req.input.marker,
			next_marker: if result.is_truncated == Some(true) { marker } else { None },
			..Default::default()
		}))
	}
	async fn list_buckets(&self, req: S3Request<ListBucketsInput>) -> S3Result<S3Response<ListBucketsOutput>> {
		let access = &req.credentials.as_ref().ok_or_else(|| s3s::s3_error!(AccessDenied))?.access_key;
		let connection = self.0.pools.foreground.get().await.map_err(|_| s3s::s3_error!(ServiceUnavailable))?;
		let rows = connection
			.query("SELECT id,client_name FROM virtual_bucket WHERE NOT deleted ORDER BY client_name", &[])
			.await
			.map_err(|_| s3s::s3_error!(ServiceUnavailable))?;
		drop(connection);
		let mut buckets = Vec::new();
		for row in rows {
			match crate::management::keys::authorize_with_pool(&self.0.management, &self.0.pools.foreground, access, row.get(0), "list_bucket").await {
				Ok(_) => buckets.push(Bucket {
					name: Some(row.get(1)),
					..Default::default()
				}),
				Err(e) if e.status == 403 => {}
				Err(_) => return Err(s3s::s3_error!(ServiceUnavailable)),
			}
		}
		Ok(S3Response::new(ListBucketsOutput {
			buckets: Some(buckets),
			..Default::default()
		}))
	}
	async fn head_bucket(&self, _req: S3Request<HeadBucketInput>) -> S3Result<S3Response<HeadBucketOutput>> {
		Ok(S3Response::new(HeadBucketOutput::default()))
	}
	async fn get_bucket_location(&self, _req: S3Request<GetBucketLocationInput>) -> S3Result<S3Response<GetBucketLocationOutput>> {
		Ok(S3Response::new(GetBucketLocationOutput {
			location_constraint: (self.0.frontend.region != "us-east-1").then(|| BucketLocationConstraint::from(self.0.frontend.region.clone())),
		}))
	}
	async fn put_object(&self, req: S3Request<PutObjectInput>) -> S3Result<S3Response<PutObjectOutput>> {
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		let receipt = crate::objects::put::put(self.0.clone(), req, bucket).await?;
		Ok(S3Response::new(PutObjectOutput {
			version_id: receipt.version_id,
			e_tag: Some(s3s::dto::ETag::Strong(receipt.etag.trim_matches('"').to_owned())),
			..Default::default()
		}))
	}
	async fn get_object(&self, req: S3Request<GetObjectInput>) -> S3Result<S3Response<GetObjectOutput>> {
		if req.input.part_number.is_some() {
			return Err(s3s::s3_error!(NotImplemented));
		}
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		let plan = match req.input.version_id.as_deref() {
			Some(version) => crate::objects::versions::plan(&self.0, bucket, &req.input.key, version, req.input.range).await?,
			None => crate::objects::get::plan(&self.0, bucket, &req.input.key, req.input.range).await?,
		};
		crate::objects::get::conditions(
			&plan,
			req.input.if_match.as_ref(),
			req.input.if_none_match.as_ref(),
			req.input.if_modified_since.as_ref(),
			req.input.if_unmodified_since.as_ref(),
		)?;
		let body = crate::objects::get::open(self.0.clone(), &plan, false).await?;
		let mut response = crate::objects::get::output(&plan, body);
		if !plan.ranged
			&& req.input.checksum_mode.as_ref().is_some_and(|m| m.as_str() == "ENABLED")
			&& let Some(value) = crate::objects::checksum::load(&self.0, plan.revision).await?
		{
			use crate::objects::checksum::Fields;
			response.output.set_checksum(&value);
			response.output.checksum_type = Some(ChecksumType::from(value.contract.kind.wire().to_owned()));
		}
		if let Some(value) = req.input.response_content_type {
			response.output.content_type = Some(value);
		}
		if let Some(value) = req.input.response_content_language {
			response.output.content_language = Some(value);
		}
		if let Some(value) = req.input.response_content_encoding {
			response.output.content_encoding = Some(value);
		}
		if let Some(value) = req.input.response_content_disposition {
			response.output.content_disposition = Some(value);
		}
		if let Some(value) = req.input.response_cache_control {
			response.output.cache_control = Some(value);
		}
		if let Some(value) = req.input.response_expires {
			let mut formatted = Vec::new();
			value
				.format(TimestampFormat::HttpDate, &mut formatted)
				.map_err(crate::objects::model::unavailable)?;
			response.output.expires = Some(String::from_utf8(formatted).map_err(crate::objects::model::unavailable)?);
		}
		Ok(response)
	}
	async fn head_object(&self, req: S3Request<HeadObjectInput>) -> S3Result<S3Response<HeadObjectOutput>> {
		if req.input.part_number.is_some() {
			return Err(s3s::s3_error!(NotImplemented));
		}
		let bucket = *req.extensions.get::<uuid::Uuid>().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		let plan = match req.input.version_id.as_deref() {
			Some(version) => crate::objects::versions::plan(&self.0, bucket, &req.input.key, version, req.input.range).await?,
			None => crate::objects::get::plan(&self.0, bucket, &req.input.key, req.input.range).await?,
		};
		crate::objects::get::conditions(
			&plan,
			req.input.if_match.as_ref(),
			req.input.if_none_match.as_ref(),
			req.input.if_modified_since.as_ref(),
			req.input.if_unmodified_since.as_ref(),
		)?;
		crate::objects::get::open(self.0.clone(), &plan, true).await?;
		let output = crate::objects::get::output(&plan, None).output;
		let mut output = HeadObjectOutput {
			version_id: output.version_id,
			content_length: output.content_length,
			e_tag: output.e_tag,
			last_modified: output.last_modified,
			metadata: output.metadata,
			content_type: output.content_type,
			content_encoding: output.content_encoding,
			content_disposition: output.content_disposition,
			cache_control: output.cache_control,
			..Default::default()
		};
		if !plan.ranged
			&& req.input.checksum_mode.as_ref().is_some_and(|m| m.as_str() == "ENABLED")
			&& let Some(value) = crate::objects::checksum::load(&self.0, plan.revision).await?
		{
			use crate::objects::checksum::Fields;
			output.set_checksum(&value);
			output.checksum_type = Some(ChecksumType::from(value.contract.kind.wire().to_owned()));
		}
		Ok(S3Response::new(output))
	}
}
