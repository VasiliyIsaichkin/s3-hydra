use super::{
	super::{
		ObjectService,
		model::{PayloadFacts, VerifiedReplica, unavailable},
		registry::Source,
	},
	manifest::Part,
};
use s3s::S3Result;
use sha2::{Digest, Sha256};
use std::time::Duration;
use uuid::Uuid;

/// A transport receipt is persisted before this read. Per-part digests validate
/// the concatenation, while an independent incremental hash produces full SHA256.
pub async fn verify(service: &ObjectService, source: &Source, key: &str, expected: &serde_json::Value, receipt: &serde_json::Value) -> S3Result<PayloadFacts> {
	let parts: Vec<Part> = serde_json::from_value(expected["manifest"].clone()).map_err(unavailable)?;
	if parts.is_empty() {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let _credits = tokio::time::timeout(Duration::from_secs(10), service.memory.clone().acquire_many_owned(1024 * 1024))
		.await
		.map_err(unavailable)?
		.map_err(unavailable)?;
	let etag = receipt["nativeEtag"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	service.budget.observe();
	let version = receipt["nativeVersion"].as_str();
	let response = source
		.native
		.client
		.get_object()
		.bucket(&source.native.descriptor.bucket)
		.key(key)
		.if_match(etag)
		.set_version_id(version.map(str::to_owned))
		.send()
		.await
		.map_err(unavailable)?;
	let size = expected["size"].as_i64().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	if response.e_tag.as_deref() != Some(etag)
		|| response.content_length != Some(size)
		|| version.is_some_and(|v| response.version_id.as_deref() != Some(v) && !(v == "null" && response.version_id.is_none()))
	{
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let properties = super::super::model::Properties {
		content_type: response.content_type,
		content_encoding: response.content_encoding,
		content_disposition: response.content_disposition,
		cache_control: response.cache_control,
		metadata: response.metadata.unwrap_or_default(),
	};
	if serde_json::to_value(&properties).map_err(unavailable)? != expected["properties"] {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let mut body = response.body;
	let mut whole = Sha256::new();
	let mut part_hash = Sha256::new();
	let mut index = 0;
	let mut part_count = 0_i64;
	let mut total = 0_i64;
	while let Some(chunk) = tokio::time::timeout(Duration::from_secs(5), body.next()).await.map_err(unavailable)? {
		let chunk = chunk.map_err(unavailable)?;
		if chunk.len() > 1024 * 1024 {
			return Err(s3s::s3_error!(SlowDown));
		}
		whole.update(&chunk);
		total += chunk.len() as i64;
		let mut bytes = chunk.as_ref();
		while !bytes.is_empty() {
			let part = parts.get(index).ok_or_else(|| s3s::s3_error!(BadDigest))?;
			let count = bytes.len().min((part.size - part_count) as usize);
			part_hash.update(&bytes[..count]);
			part_count += count as i64;
			bytes = &bytes[count..];
			if part_count == part.size {
				if part_hash.finalize_reset().as_slice() != part.sha256 {
					return Err(s3s::s3_error!(BadDigest));
				}
				index += 1;
				part_count = 0;
			}
		}
	}
	// Only the final part may be empty; it has no body chunk to advance it.
	if index + 1 == parts.len() && parts[index].size == 0 && part_hash.finalize_reset().as_slice() == parts[index].sha256 {
		index += 1;
	}
	if total != size || index != parts.len() || part_count != 0 {
		return Err(s3s::s3_error!(BadDigest));
	}
	Ok(PayloadFacts {
		size,
		sha256: whole.finalize().to_vec(),
		etag: expected["etag"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.into(),
		properties,
	})
}

pub async fn finalize(
	service: &ObjectService,
	operation: Uuid,
	attempt: Uuid,
	source: &Source,
	key: &str,
) -> S3Result<(PayloadFacts, VerifiedReplica, super::verification_claim::Claim)> {
	let claim = super::verification_claim::acquire(service, attempt).await?;
	finalize_claimed(service, operation, attempt, source, key, claim).await
}

pub async fn finalize_claimed(
	service: &ObjectService,
	operation: Uuid,
	attempt: Uuid,
	source: &Source,
	key: &str,
	claim: super::verification_claim::Claim,
) -> S3Result<(PayloadFacts, VerifiedReplica, super::verification_claim::Claim)> {
	let row = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one(
			"SELECT expected_native_state,native_result FROM mutation_attempt WHERE id=$1 AND operation_id=$2 AND source_id=$3 AND request_phase='publish_dispatched'",
			&[&attempt, &operation, &source.id],
		)
		.await
		.map_err(unavailable)?;
	let expected: serde_json::Value = row.get(0);
	let raw: serde_json::Value = row.get(1);
	let receipt = &raw["multipartTransport"];
	let mut facts = verify(service, source, key, &expected, receipt).await?;
	let native_etag = receipt["nativeEtag"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.to_owned();
	let native_version = super::super::versions::native_identity(
		service,
		operation,
		source,
		key,
		receipt["nativeVersion"].as_str().map(str::to_owned),
		&native_etag,
		facts.size,
	)
	.await?;
	facts.etag = expected["etag"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.to_owned();
	let value = serde_json::json!({"size":facts.size,"sha256":facts.sha256,"etag":facts.etag,"properties":facts.properties});
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let changed = tx.execute("UPDATE mutation_attempt SET expected_native_state=expected_native_state||$2,updated_at=clock_timestamp() WHERE id=$1 AND request_phase='publish_dispatched' AND native_result ? 'multipartTransport' AND verify_token=$3 AND verify_until>clock_timestamp()",&[&attempt,&value,&claim.token]).await.map_err(unavailable)?;
	if changed != 1 {
		return Err(s3s::s3_error!(OperationAborted));
	}
	super::state::commit_operation(service, tx, operation).await?;
	Ok((
		facts,
		VerifiedReplica {
			verification_token: Some(claim.token),
			attempt,
			source: source.id,
			native_etag,
			native_version,
			config_generation: source.config,
			credential_generation: source.credential,
		},
		claim,
	))
}
