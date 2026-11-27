use super::{ObjectService, model::*, registry::Source, state};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	primitives::ByteStream,
	types::{CompletedMultipartUpload, CompletedPart},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::BytesMut;
use futures_util::StreamExt;
use md5::Md5;
use s3s::{S3Request, S3Result, dto::PutObjectInput};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const PART: usize = 8 * 1024 * 1024;
fn native_error(code: Option<&str>) -> s3s::S3Error {
	match code {
		Some("PreconditionFailed") => s3s::s3_error!(PreconditionFailed),
		_ => s3s::s3_error!(ServiceUnavailable),
	}
}

pub async fn put(service: Arc<ObjectService>, req: S3Request<PutObjectInput>, bucket: uuid::Uuid) -> S3Result<MutationReceipt> {
	for name in req.headers.keys().map(|h| h.as_str()) {
		if name.starts_with("x-amz-server-side-encryption")
			|| name.starts_with("x-amz-object-lock-")
			|| name.starts_with("x-amz-grant-")
			|| name.starts_with("x-amz-tagging")
			|| matches!(
				name,
				"x-amz-acl"
					| "x-amz-storage-class"
					| "content-language"
					| "expires" | "x-amz-website-redirect-location"
					| "x-amz-request-payer"
					| "x-amz-expected-bucket-owner"
			) {
			return Err(s3s::s3_error!(NotImplemented));
		}
	}
	let trailer_names = req
		.headers
		.get("x-amz-trailer")
		.and_then(|v| v.to_str().ok())
		.map(|v| v.split(',').map(|v| v.trim().to_lowercase()).collect())
		.unwrap_or_default();
	let integrity = super::integrity::Integrity::new(&req.input, trailer_names)?;
	super::capabilities::require(&service, bucket, "basic", "PutGetHead", "functional_positive").await?;
	let trailing = req.trailing_headers.clone();
	let _slot = if req.extensions.get::<super::copy::ReadReserved>().is_some() {
		// Copy already owns a bounded source stream. Never queue with that reservation.
		service.requests.clone().try_acquire_owned().map_err(|_| s3s::s3_error!(SlowDown))?
	} else {
		super::read_admission::acquire(&service.requests, service.read_waiters.as_ref()).await?
	};
	let versioned = super::capabilities::history_for_write(&service, bucket).await? == super::version_mode::Mode::Enabled;
	let known = req.input.content_length.and_then(|v| usize::try_from(v).ok());
	let small = known.is_some_and(|v| v <= service.small_threshold);
	if !small {
		super::capabilities::require(&service, bucket, "staging_preserves_current", "Multipart", "functional_positive_negative").await?;
	}
	let mut sources = service.registry.sources(&service, bucket).await?;
	let mut credits = if small {
		known.unwrap_or(0).max(1)
	} else if sources.len() > 1 {
		super::fanout_stream::budget(sources.len(), service.queue_chunks, service.chunk_bytes).ok_or_else(|| s3s::s3_error!(SlowDown))?
	} else {
		PART + 262144
	};
	if req
		.headers
		.get("content-encoding")
		.and_then(|h| h.to_str().ok())
		.is_some_and(|h| h.split(',').any(|v| v.trim() == "aws-chunked"))
	{
		credits = credits
			.checked_add(service.frontend.max_signed_chunk_bytes)
			.ok_or_else(|| s3s::s3_error!(SlowDown))?;
	}
	if credits > service.memory_bytes {
		return Err(s3s::s3_error!(SlowDown));
	}
	let _credits = tokio::time::timeout(std::time::Duration::from_secs(10), service.memory.clone().acquire_many_owned(credits as u32))
		.await
		.map_err(|_| s3s::s3_error!(SlowDown))?
		.map_err(unavailable)?;
	let headers: Vec<_> = [
		"if-match",
		"if-none-match",
		"content-type",
		"content-encoding",
		"content-length",
		"content-md5",
		"x-amz-content-sha256",
	]
	.into_iter()
	.map(|name| (name, req.headers.get(name).and_then(|v| v.to_str().ok())))
	.collect();
	let canonical = serde_json::to_vec(&(bucket, &req.input.key, req.credentials.as_ref().map(|c| c.access_key.as_str()), headers)).map_err(unavailable)?;
	let digest = Sha256::digest(canonical).into();
	let lease = if versioned {
		state::prepare_body(&service, bucket, &req.input.key, digest).await?
	} else {
		state::prepare(&service, bucket, &req.input.key, digest).await?
	};
	let _renewal = state::renew(service.clone(), lease.clone());
	let authorization = req
		.extensions
		.get::<super::client_auth::Authorization>()
		.ok_or_else(|| s3s::s3_error!(AccessDenied))?;
	if let Err(error) = super::client_auth::bind(&service, lease.operation, authorization).await {
		let _ = state::failed(&service, &lease).await;
		return Err(error);
	}
	let (source, conditions) = match super::conditions::select(&service, &lease, &mut sources, &req.input).await {
		Ok(selected) => selected,
		Err(error) => {
			let _ = state::failed(&service, &lease).await;
			return Err(error);
		}
	};
	let attempt = state::attempt(&service, &lease, &source).await?;
	let operation = if small { "PutObject" } else { "CompleteMultipartUpload" };
	for (needed, feature) in [
		(conditions.if_match.is_some(), "if_match"),
		(conditions.if_none_match.is_some(), "if_none_match"),
	] {
		if needed && let Err(error) = super::capabilities::require(&service, bucket, feature, operation, "functional_positive_negative").await {
			let _ = state::failed(&service, &lease).await;
			return Err(error);
		}
	}
	let input = req.input;
	// s3s installs the decoder only for a validated streaming payload mode.
	let decoded_transport = req.headers.get("x-amz-content-sha256").and_then(|v| v.to_str().ok()).is_some_and(|v| {
		matches!(
			v,
			"STREAMING-AWS4-HMAC-SHA256-PAYLOAD" | "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER" | "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
		)
	});
	let properties = Properties {
		content_type: input.content_type.as_ref().map(ToString::to_string),
		content_encoding: input.content_encoding.as_ref().and_then(|encoding| {
			let remaining = encoding
				.split(',')
				.map(str::trim)
				.filter(|v| !decoded_transport || *v != "aws-chunked")
				.collect::<Vec<_>>()
				.join(", ");
			(!remaining.is_empty()).then_some(remaining)
		}),
		content_disposition: input.content_disposition.clone(),
		cache_control: input.cache_control.clone(),
		metadata: input.metadata.clone().unwrap_or_default(),
	};
	if sources.len() > 1 || versioned {
		let write = super::fanout::FanoutWrite {
			staged: versioned,
			target_revision: None,
			lease: lease.clone(),
			sources,
			first_attempt: attempt,
			first_conditions: conditions,
			input,
			properties,
			integrity,
			trailing,
			credits: _credits,
			slot: _slot,
		};
		return if small {
			super::fanout::small(service.clone(), write).await
		} else {
			super::fanout_stream::large(service.clone(), write).await
		};
	}
	let result = transfer(
		&service,
		&source,
		attempt,
		Transfer {
			input,
			properties,
			small,
			integrity,
			trailing,
			conditions,
		},
	)
	.await;
	match result {
		Ok((facts, copy)) => {
			state::completed(&service, &lease, &facts, &copy).await?;
			state::commit_verified(&service, &lease, &facts, &copy).await
		}
		Err(error) => {
			let pending = if let Ok(db) = service.pools.foreground.get().await {
				db.query_one("SELECT request_phase,native_upload_id FROM mutation_attempt WHERE id=$1", &[&attempt])
					.await
					.ok()
					.map(|row| (row.get::<_, String>(0), row.get::<_, Option<String>>(1)))
			} else {
				None
			};
			let mut definitely_failed = pending.as_ref().is_some_and(|(phase, _)| phase == "prepared");
			if let Some((_, Some(upload))) = pending.filter(|(phase, _)| phase != "publish_dispatched")
				&& source
					.native
					.client
					.abort_multipart_upload()
					.bucket(&source.native.descriptor.bucket)
					.key(input_key(&lease))
					.upload_id(upload)
					.send()
					.await
					.is_ok()
			{
				let _ = state::phase(&service, attempt, "aborted", None).await;
				definitely_failed = true;
			}
			if definitely_failed {
				let _ = state::failed(&service, &lease).await;
			} else {
				let _ = crate::state::operations::mark_indeterminate(&service.pools.foreground, &lease).await;
			}
			Err(error)
		}
	}
}

fn input_key(lease: &crate::state::types::Lease) -> String {
	String::from_utf8_lossy(&lease.key).into_owned()
}

struct Transfer {
	input: PutObjectInput,
	properties: Properties,
	small: bool,
	integrity: super::integrity::Integrity,
	trailing: Option<s3s::TrailingHeaders>,
	conditions: super::conditions::TargetConditions,
}

async fn transfer(service: &ObjectService, source: &Source, attempt: uuid::Uuid, transfer: Transfer) -> S3Result<(PayloadFacts, VerifiedReplica)> {
	let Transfer {
		mut input,
		properties,
		small,
		mut integrity,
		trailing,
		conditions,
	} = transfer;
	let client = &source.native.client;
	let bucket = &source.native.descriptor.bucket;
	let key = &input.key;
	let upload = if !small {
		state::phase(service, attempt, "create_dispatched", None).await?;
		let result = client
			.create_multipart_upload()
			.bucket(bucket)
			.key(key)
			.set_content_type(properties.content_type.clone())
			.set_content_encoding(properties.content_encoding.clone())
			.set_content_disposition(properties.content_disposition.clone())
			.set_cache_control(properties.cache_control.clone())
			.set_metadata(Some(properties.metadata.clone()))
			.send()
			.await
			.map_err(|e| native_error(e.code()))?;
		let id = result.upload_id.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
		state::phase(service, attempt, "staging", Some(&id)).await?;
		Some(id)
	} else {
		None
	};
	let mut body = input.body.take().unwrap_or_else(|| s3s::dto::StreamingBlob::from_bytes(bytes::Bytes::new()));
	let mut buffer = BytesMut::with_capacity(if small { input.content_length.unwrap_or(0).max(0) as usize } else { PART });
	let mut md5 = Md5::new();
	let mut sha = Sha256::new();
	let mut size = 0_i64;
	let mut parts = Vec::new();
	while let Some(chunk) = tokio::time::timeout(std::time::Duration::from_secs(5), body.next())
		.await
		.map_err(|_| s3s::s3_error!(RequestTimeout))?
	{
		let mut chunk = chunk.map_err(|_| s3s::s3_error!(BadDigest))?;
		size = size.checked_add(chunk.len() as i64).ok_or_else(|| s3s::s3_error!(EntityTooLarge))?;
		if small && size as usize > service.small_threshold {
			return Err(s3s::s3_error!(IncompleteBody));
		}
		md5.update(&chunk);
		sha.update(&chunk);
		integrity.update(&chunk);
		while !chunk.is_empty() {
			let count = chunk.len().min(PART - buffer.len());
			buffer.extend_from_slice(&chunk.split_to(count));
			if !small && buffer.len() == PART {
				upload_part(
					source,
					key,
					upload.as_deref().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?,
					buffer.split().freeze(),
					&mut parts,
				)
				.await?;
			}
		}
	}
	if input.content_length.is_some_and(|expected| expected != size) {
		return Err(s3s::s3_error!(IncompleteBody));
	}
	let md5 = md5.finalize();
	if input.content_md5.as_ref().is_some_and(|expected| STANDARD.encode(md5) != *expected) {
		return Err(s3s::s3_error!(BadDigest));
	}
	let etag = format!("\"{}\"", md5.iter().map(|byte| format!("{byte:02x}")).collect::<String>());
	let digest = sha.finalize().to_vec();
	integrity.verify(&md5, &digest, trailing)?;
	let facts = PayloadFacts {
		size,
		sha256: digest,
		etag,
		properties,
	};
	state::ready(service, attempt, &facts, &conditions).await?;
	let (native_etag, native_version) = if let Some(upload) = upload {
		if !buffer.is_empty() || parts.is_empty() {
			upload_part(source, key, &upload, buffer.freeze(), &mut parts).await?;
		}
		state::phase(service, attempt, "publish_dispatched", None).await?;
		let request = client
			.complete_multipart_upload()
			.bucket(bucket)
			.key(key)
			.upload_id(&upload)
			.set_if_match(conditions.if_match.clone())
			.set_if_none_match(conditions.if_none_match.clone())
			.multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(parts)).build());
		let result = source.native.complete(request).await.map_err(|e| native_error(e.code()))?;
		(result.e_tag, result.version_id)
	} else {
		state::phase(service, attempt, "publish_dispatched", None).await?;
		let result = client
			.put_object()
			.bucket(bucket)
			.key(key)
			.content_length(size)
			.set_if_match(conditions.if_match)
			.set_if_none_match(conditions.if_none_match)
			.body(ByteStream::from(buffer.freeze()))
			.set_content_type(facts.properties.content_type.clone())
			.set_content_encoding(facts.properties.content_encoding.clone())
			.set_content_disposition(facts.properties.content_disposition.clone())
			.set_cache_control(facts.properties.cache_control.clone())
			.set_metadata(Some(facts.properties.metadata.clone()))
			.send()
			.await
			.map_err(|e| native_error(e.code()))?;
		(result.e_tag, result.version_id)
	};
	let native_etag = native_etag.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let operation: uuid::Uuid = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one("SELECT operation_id FROM mutation_attempt WHERE id=$1", &[&attempt])
		.await
		.map_err(unavailable)?
		.get(0);
	let native_version = super::versions::native_identity(service, operation, source, key, native_version, &native_etag, facts.size).await?;
	Ok((
		facts,
		VerifiedReplica {
			verification_token: None,
			attempt,
			source: source.id,
			native_etag,
			native_version,
			config_generation: source.config,
			credential_generation: source.credential,
		},
	))
}

async fn upload_part(source: &Source, key: &str, upload: &str, body: bytes::Bytes, parts: &mut Vec<CompletedPart>) -> S3Result<()> {
	if parts.len() >= 10000 {
		return Err(s3s::s3_error!(EntityTooLarge));
	}
	let number = parts.len() as i32 + 1;
	let result = source
		.native
		.client
		.upload_part()
		.bucket(&source.native.descriptor.bucket)
		.key(key)
		.upload_id(upload)
		.part_number(number)
		.content_length(body.len() as i64)
		.body(ByteStream::from(body))
		.send()
		.await
		.map_err(|e| native_error(e.code()))?;
	let etag = result.e_tag.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	parts.push(CompletedPart::builder().part_number(number).e_tag(etag).build());
	Ok(())
}
