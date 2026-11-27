use super::super::checksum::Fields;
use super::{
	super::{ObjectService, model::unavailable},
	part_state::{self, Facts},
	part_stream::{self, Branch, Chunk, Lifetime},
	state,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use md5::Md5;
use s3s::{S3Request, S3Result, dto::*};
use sha2::{Digest, Sha256};
use std::sync::{Arc, OnceLock};
use tokio::sync::Semaphore;
use uuid::Uuid;

pub async fn upload(service: Arc<ObjectService>, req: S3Request<UploadPartInput>, bucket: Uuid) -> S3Result<UploadPartOutput> {
	upload_reserved(service, req, bucket, None).await
}

pub(crate) async fn upload_reserved(
	service: Arc<ObjectService>,
	mut req: S3Request<UploadPartInput>,
	bucket: Uuid,
	reservation: Option<Arc<Lifetime>>,
) -> S3Result<UploadPartOutput> {
	if req
		.headers
		.keys()
		.any(|h| h.as_str().starts_with("x-amz-server-side-encryption") || matches!(h.as_str(), "x-amz-request-payer" | "x-amz-expected-bucket-owner"))
	{
		return Err(s3s::s3_error!(NotImplemented));
	}
	let length = req.input.content_length.ok_or_else(|| s3s::s3_error!(MissingContentLength))?;
	if !(1..=10000).contains(&req.input.part_number) {
		return Err(s3s::s3_error!(InvalidArgument));
	}
	if !(0..=5368709120).contains(&length) {
		return Err(s3s::s3_error!(EntityTooLarge));
	}
	let auth = state::authorization(&req)?;
	let sources = service.registry.sources(&service, bucket).await?;
	let budget = super::super::fanout_stream::budget(sources.len(), service.queue_chunks, service.chunk_bytes).ok_or_else(|| s3s::s3_error!(SlowDown))?;
	let life = if let Some(life) = reservation {
		life
	} else {
		let slot = service.requests.clone().try_acquire_owned().map_err(|_| s3s::s3_error!(SlowDown))?;
		let signed = req
			.headers
			.get("x-amz-content-sha256")
			.and_then(|v| v.to_str().ok())
			.is_some_and(|v| v.starts_with("STREAMING-"));
		let reserved = budget
			.checked_add(if signed { service.frontend.max_signed_chunk_bytes } else { 0 })
			.ok_or_else(|| s3s::s3_error!(SlowDown))?;
		if reserved > service.memory_bytes {
			return Err(s3s::s3_error!(SlowDown));
		}
		let credits = tokio::time::timeout(std::time::Duration::from_secs(10), service.memory.clone().acquire_many_owned(reserved as u32))
			.await
			.map_err(|_| s3s::s3_error!(SlowDown))?
			.map_err(unavailable)?;
		Arc::new(Lifetime {
			_credits: credits,
			_slot: slot,
		})
	};
	// Record reserved credits before opening any native body streams.
	service.budget.observe();
	let trailer_names: Vec<String> = req
		.headers
		.get("x-amz-trailer")
		.and_then(|v| v.to_str().ok())
		.map(|v| v.split(',').map(|v| v.trim().to_lowercase()).collect())
		.unwrap_or_default();
	let input = PutObjectInput {
		bucket: req.input.bucket.clone(),
		key: req.input.key.clone(),
		content_length: Some(length),
		content_md5: req.input.content_md5.clone(),
		checksum_crc32: req.input.checksum_crc32.clone(),
		checksum_crc32c: req.input.checksum_crc32c.clone(),
		checksum_crc64nvme: req.input.checksum_crc64nvme.clone(),
		checksum_sha1: req.input.checksum_sha1.clone(),
		checksum_sha256: req.input.checksum_sha256.clone(),
		checksum_sha512: req.input.checksum_sha512.clone(),
		checksum_md5: req.input.checksum_md5.clone(),
		checksum_xxhash64: req.input.checksum_xxhash64.clone(),
		checksum_xxhash3: req.input.checksum_xxhash3.clone(),
		checksum_xxhash128: req.input.checksum_xxhash128.clone(),
		..Default::default()
	};
	let mut integrity = super::super::integrity::Integrity::new(&input, trailer_names.clone())?;
	let (w, targets) = part_state::claim(
		&service,
		part_state::Claim {
			auth: &auth,
			bucket,
			key: &req.input.key,
			upload: &req.input.upload_id,
			number: req.input.part_number,
			length,
		},
		sources,
	)
	.await?;
	if let Some(contract) = &w.checksum {
		let consistent = req.input.selected(contract.algorithm).and_then(|_| {
			let expected = contract.algorithm.name();
			let trailer = format!("x-amz-checksum-{}", expected.to_lowercase());
			if req.input.checksum_algorithm.as_ref().is_some_and(|a| a.as_str() != expected)
				|| req
					.headers
					.get("x-amz-sdk-checksum-algorithm")
					.is_some_and(|v| v.to_str().ok() != Some(expected))
				|| trailer_names.len() > 1
				|| trailer_names.iter().any(|name| name != &trailer)
			{
				return Err(s3s::s3_error!(InvalidRequest));
			}
			Ok(())
		});
		if let Err(error) = consistent {
			let _ = part_state::failed(&service, &w).await;
			return Err(error);
		}
		integrity.select(contract.algorithm);
	}
	let _renew = super::part_receipts::renew(service.clone(), w.clone());
	let shared = Arc::new(OnceLock::new());
	let mut body = req.input.body.take().unwrap_or_else(|| StreamingBlob::from_bytes(Bytes::new()));
	let slots = Arc::new(Semaphore::new((budget / service.chunk_bytes).max(2)));
	let mut branches = Vec::new();
	let mut results = None;
	if length > 0 {
		let started = part_stream::start(service.clone(), w.clone(), targets, shared.clone(), life.clone()).await;
		branches = started.0;
		results = Some(started.1);
	}
	let transferred = transfer(
		&service,
		Transfer {
			body: &mut body,
			branches: &mut branches,
			input: &input,
			integrity,
			contract: w.checksum.clone(),
			trailing: req.trailing_headers.clone(),
			life: life.clone(),
			slots,
		},
	)
	.await;
	let (facts, last) = match transferred {
		Ok(value) => value,
		Err(error) => {
			drop(branches);
			let _ = part_state::failed(&service, &w).await;
			return Err(error);
		}
	};
	if let Err(error) = part_state::validated(&service, &w, &facts).await {
		drop(branches);
		let _ = part_state::failed(&service, &w).await;
		return Err(error);
	}
	let _ = shared.set(facts.clone());
	if length == 0 {
		let sources = service.registry.sources(&service, bucket).await?;
		// Reload exact mappings; the claim already recorded every native target.
		let db = service.pools.foreground.get().await.map_err(unavailable)?;
		let rows = db
			.query("SELECT source_id,native_upload_id FROM multipart_part_native WHERE write_id=$1", &[&w.id])
			.await
			.map_err(unavailable)?;
		let targets = sources
			.into_iter()
			.filter_map(|source| {
				rows.iter()
					.find(|r| r.get::<_, Uuid>(0) == source.id)
					.map(|r| part_state::Destination { source, upload: r.get(1) })
			})
			.collect();
		let started = part_stream::start(service.clone(), w.clone(), targets, shared.clone(), life.clone()).await;
		branches = started.0;
		results = Some(started.1);
	}
	if let Some(last) = last
		&& let Err(error) = part_stream::distribute(&mut branches, last).await
	{
		drop(branches);
		let _ = part_state::failed(&service, &w).await;
		return Err(error);
	}
	drop(branches);
	let mut results = results.expect("native part workers");
	while let Some(verified) = results.recv().await {
		if verified && part_state::accept(&service, &w, &facts).await? {
			let mut output = UploadPartOutput {
				e_tag: Some(ETag::Strong(facts.etag.trim_matches('"').into())),
				checksum_sha256: req.input.checksum_sha256,
				..Default::default()
			};
			if let Some(value) = &facts.checksum {
				output.set_checksum(value);
			}
			return Ok(output);
		}
	}
	part_state::failed(&service, &w).await?;
	Err(s3s::s3_error!(ServiceUnavailable))
}

struct Transfer<'a> {
	body: &'a mut StreamingBlob,
	branches: &'a mut Vec<Branch>,
	input: &'a PutObjectInput,
	integrity: super::super::integrity::Integrity,
	contract: Option<super::super::checksum::Contract>,
	trailing: Option<s3s::TrailingHeaders>,
	life: Arc<Lifetime>,
	slots: Arc<Semaphore>,
}

async fn transfer(service: &ObjectService, transfer: Transfer<'_>) -> S3Result<(Facts, Option<Bytes>)> {
	let Transfer {
		body,
		branches,
		input,
		mut integrity,
		contract,
		trailing,
		life,
		slots,
	} = transfer;
	let mut md5 = Md5::new();
	let mut sha = Sha256::new();
	let mut size = 0_i64;
	let mut buffer = BytesMut::with_capacity(service.chunk_bytes);
	let mut pending = None;
	let mut permit = Some(slots.clone().acquire_owned().await.map_err(unavailable)?);
	while let Some(frame) = tokio::time::timeout(std::time::Duration::from_secs(5), body.next())
		.await
		.map_err(|_| s3s::s3_error!(RequestTimeout))?
	{
		let frame = frame.map_err(|_| s3s::s3_error!(BadDigest))?;
		size = size.checked_add(frame.len() as i64).ok_or_else(|| s3s::s3_error!(EntityTooLarge))?;
		if Some(size) > input.content_length {
			return Err(s3s::s3_error!(IncompleteBody));
		}
		md5.update(&frame);
		sha.update(&frame);
		integrity.update(&frame);
		let mut bytes = frame.as_ref();
		while !bytes.is_empty() {
			let take = bytes.len().min(service.chunk_bytes - buffer.len());
			buffer.extend_from_slice(&bytes[..take]);
			bytes = &bytes[take..];
			if buffer.len() == service.chunk_bytes {
				let data = Bytes::from_owner(Chunk {
					bytes: buffer.split().freeze(),
					_permit: permit.take().expect("producer credit"),
					_life: life.clone(),
				});
				if let Some(previous) = pending.replace(data) {
					part_stream::distribute(branches, previous).await?;
				}
				permit = Some(
					tokio::time::timeout(std::time::Duration::from_secs(5), slots.clone().acquire_owned())
						.await
						.map_err(unavailable)?
						.map_err(unavailable)?,
				);
			}
		}
	}
	if Some(size) != input.content_length {
		return Err(s3s::s3_error!(IncompleteBody));
	}
	if !buffer.is_empty() {
		let data = Bytes::from_owner(Chunk {
			bytes: buffer.freeze(),
			_permit: permit.take().expect("producer credit"),
			_life: life,
		});
		if let Some(previous) = pending.replace(data) {
			part_stream::distribute(branches, previous).await?;
		}
	}
	let md5 = md5.finalize().to_vec();
	let sha = sha.finalize().to_vec();
	if input.content_md5.as_ref().is_some_and(|v| *v != STANDARD.encode(&md5)) {
		return Err(s3s::s3_error!(BadDigest));
	}
	let actual = integrity.verify(&md5, &sha, trailing)?;
	let checksum = contract.map(|contract| {
		let value = contract.algorithm.get(&actual).expect("selected hasher").to_owned();
		super::super::checksum::Value { contract, value }
	});
	let etag = format!("\"{}\"", md5.iter().map(|b| format!("{b:02x}")).collect::<String>());
	Ok((Facts { md5, sha, etag, checksum }, pending))
}
