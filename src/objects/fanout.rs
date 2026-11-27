use super::{ObjectService, conditions::TargetConditions, integrity::Integrity, model::*, registry::Source, settlement, state};
use crate::state::types::Lease;
use aws_sdk_s3::{error::ProvideErrorMetadata, primitives::ByteStream};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use md5::Md5;
use s3s::{S3Result, dto::PutObjectInput};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use uuid::Uuid;

pub struct FanoutWrite {
	pub staged: bool,
	pub target_revision: Option<Uuid>,
	pub lease: Lease,
	pub sources: Vec<Source>,
	pub first_attempt: Uuid,
	pub first_conditions: TargetConditions,
	pub input: PutObjectInput,
	pub properties: Properties,
	pub integrity: Integrity,
	pub trailing: Option<s3s::TrailingHeaders>,
	pub credits: OwnedSemaphorePermit,
	pub slot: OwnedSemaphorePermit,
}
pub(super) struct Lifetime {
	pub(super) _credits: OwnedSemaphorePermit,
	pub(super) _slot: OwnedSemaphorePermit,
}
struct Payload {
	bytes: Bytes,
	_lifetime: Arc<Lifetime>,
}
impl AsRef<[u8]> for Payload {
	fn as_ref(&self) -> &[u8] {
		&self.bytes
	}
}
struct Publication {
	lease: Lease,
	source: Source,
	attempt: Uuid,
	conditions: TargetConditions,
	facts: Arc<PayloadFacts>,
	body: Bytes,
}

pub async fn small(service: Arc<ObjectService>, mut write: FanoutWrite) -> S3Result<MutationReceipt> {
	let lifetime = Arc::new(Lifetime {
		_credits: write.credits,
		_slot: write.slot,
	});
	let validated = validate(&service, &mut write.input, write.properties, write.integrity, write.trailing).await;
	let (body, mut facts) = match validated {
		Ok(value) => value,
		Err(error) => {
			let _ = state::failed(&service, &write.lease).await;
			return Err(error);
		}
	};
	retain_logical_etag(&service, &mut facts, write.target_revision).await?;
	let facts = Arc::new(facts);
	let body = Bytes::from_owner(Payload {
		bytes: body,
		_lifetime: lifetime.clone(),
	});
	let mut publications = Vec::new();
	for (index, source) in write.sources.into_iter().enumerate() {
		let attempt = if index == 0 {
			write.first_attempt
		} else {
			state::attempt(&service, &write.lease, &source).await?
		};
		let conditions = if index == 0 {
			write.first_conditions.clone()
		} else {
			match super::conditions::put(&service, &write.lease, &source, &write.input).await {
				Ok(value) => value,
				Err(_) => {
					state::phase(&service, attempt, "rejected", None).await?;
					continue;
				}
			}
		};
		if let Err(error) = state::ready(&service, attempt, &facts, &conditions).await {
			let _ = state::failed(&service, &write.lease).await;
			return Err(error);
		}
		publications.push(Publication {
			lease: write.lease.clone(),
			source,
			attempt,
			conditions,
			facts: facts.clone(),
			body: body.clone(),
		});
	}
	if write.staged {
		let attempts: Vec<_> = publications.iter().map(|p| (p.attempt, p.conditions.clone())).collect();
		let grant = match super::finalization::claim(&service, &write.lease, &facts, &attempts, &write.input).await {
			Ok(grant) => grant,
			Err(error) => {
				let _ = state::failed(&service, &write.lease).await;
				return Err(error);
			}
		};
		write.lease = grant.lease;
		publications.retain_mut(|p| {
			if let Some(conditions) = grant.conditions.get(&p.attempt) {
				p.conditions = conditions.clone();
				p.lease = write.lease.clone();
				true
			} else {
				false
			}
		});
	}
	let _renewal = state::renew(service.clone(), write.lease.clone());
	for publication in &publications {
		state::phase(&service, publication.attempt, "publish_armed", None).await?;
	}
	let (sender, mut receiver) = tokio::sync::mpsc::channel(publications.len().max(1));
	for publication in publications {
		let sender = sender.clone();
		let worker = service.clone();
		let guard = lifetime.clone();
		service
			.spawn_native(async move {
				let _guard = guard;
				let result = publish(&worker, publication).await;
				let _ = sender.send(result).await;
			})
			.await;
	}
	drop(sender);
	while let Some(result) = receiver.recv().await {
		if let Ok(copy) = result {
			let receipt = finish(&service, &write.lease, &facts, &copy, write.target_revision).await?;
			settlement::ready(&service, write.lease.operation).await?;
			return Ok(receipt);
		}
	}
	let pending: bool = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM mutation_attempt WHERE operation_id=$1 AND request_phase IN ('publish_armed','publish_dispatched','native_completed'))",
			&[&write.lease.operation],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	if pending {
		let _ = crate::state::operations::mark_indeterminate(&service.pools.foreground, &write.lease).await;
	} else {
		let _ = state::failed(&service, &write.lease).await;
	}
	Err(s3s::s3_error!(ServiceUnavailable))
}

pub(super) async fn finish(
	service: &ObjectService,
	lease: &Lease,
	facts: &PayloadFacts,
	copy: &VerifiedReplica,
	target: Option<Uuid>,
) -> S3Result<MutationReceipt> {
	let Some(revision) = target else {
		return state::commit_verified(service, lease, facts, copy).await;
	};
	settlement::ready(service, lease.operation).await?;
	let row = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_opt(
			r#"SELECT floor(extract(epoch FROM r.logical_last_modified))::bigint
	 FROM object_revision r JOIN replica_state s ON s.revision_id=r.id WHERE r.id=$1 AND s.source_id=$2 AND s.state='verified'
	 AND (EXISTS(SELECT 1 FROM object_head h WHERE h.head_revision_id=r.id AND h.state='live')
	 OR EXISTS(SELECT 1 FROM object_version v WHERE v.revision_id=r.id AND v.removed_at IS NULL))"#,
			&[&revision, &copy.source],
		)
		.await
		.map_err(unavailable)?
		.ok_or_else(|| s3s::s3_error!(OperationAborted))?;
	Ok(MutationReceipt {
		operation: lease.operation,
		revision,
		version_id: None,
		etag: facts.etag.clone(),
		modified: s3s::dto::Timestamp::from_unix_seconds(row.get(0)).map_err(unavailable)?,
	})
}

/// Repair materializes an existing immutable revision. Its logical ETag is
/// independent of whether this destination uses single PUT or multipart.
pub(super) async fn retain_logical_etag(service: &ObjectService, facts: &mut PayloadFacts, target: Option<Uuid>) -> S3Result<()> {
	let Some(revision) = target else {
		return Ok(());
	};
	let row = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one("SELECT bytes_count,sha256,metadata,logical_etag FROM object_revision WHERE id=$1", &[&revision])
		.await
		.map_err(unavailable)?;
	if row.get::<_, i64>(0) != facts.size
		|| row.get::<_, Vec<u8>>(1) != facts.sha256
		|| row.get::<_, serde_json::Value>(2) != serde_json::to_value(&facts.properties).map_err(unavailable)?
	{
		return Err(s3s::s3_error!(BadDigest));
	}
	facts.etag = row.get(3);
	Ok(())
}

async fn validate(
	service: &ObjectService,
	input: &mut PutObjectInput,
	properties: Properties,
	mut integrity: Integrity,
	trailing: Option<s3s::TrailingHeaders>,
) -> S3Result<(Bytes, PayloadFacts)> {
	let mut body = input.body.take().unwrap_or_else(|| s3s::dto::StreamingBlob::from_bytes(Bytes::new()));
	let mut bytes = BytesMut::with_capacity(input.content_length.unwrap_or(0).max(0) as usize);
	let mut md5 = Md5::new();
	let mut sha = Sha256::new();
	while let Some(chunk) = tokio::time::timeout(std::time::Duration::from_secs(5), body.next())
		.await
		.map_err(|_| s3s::s3_error!(RequestTimeout))?
	{
		let chunk = chunk.map_err(|_| s3s::s3_error!(BadDigest))?;
		if bytes.len() + chunk.len() > service.small_threshold {
			return Err(s3s::s3_error!(IncompleteBody));
		}
		md5.update(&chunk);
		sha.update(&chunk);
		integrity.update(&chunk);
		bytes.extend_from_slice(&chunk);
	}
	let size = bytes.len() as i64;
	if input.content_length != Some(size) {
		return Err(s3s::s3_error!(IncompleteBody));
	}
	let md5 = md5.finalize();
	let sha = sha.finalize().to_vec();
	if input.content_md5.as_ref().is_some_and(|expected| STANDARD.encode(md5) != *expected) {
		return Err(s3s::s3_error!(BadDigest));
	}
	integrity.verify(&md5, &sha, trailing)?;
	let etag = format!("\"{}\"", md5.iter().map(|byte| format!("{byte:02x}")).collect::<String>());
	Ok((
		bytes.freeze(),
		PayloadFacts {
			size,
			sha256: sha,
			etag,
			properties,
		},
	))
}

async fn publish(service: &ObjectService, publication: Publication) -> S3Result<VerifiedReplica> {
	let Publication {
		lease,
		source,
		attempt,
		conditions,
		facts,
		body,
	} = publication;
	if let Err(error) = settlement::dispatch(service, attempt, lease.dispatch_token).await {
		let _ = settlement::rejected(service, attempt, lease.dispatch_token, "DispatchNotAuthorized").await;
		return Err(error);
	}
	let key = String::from_utf8(lease.key.clone()).map_err(unavailable)?;
	let result = tokio::time::timeout(
		std::time::Duration::from_secs(15),
		source
			.native
			.client
			.put_object()
			.bucket(&source.native.descriptor.bucket)
			.key(&key)
			.content_length(facts.size)
			.set_if_match(conditions.if_match)
			.set_if_none_match(conditions.if_none_match)
			.body(ByteStream::from(body))
			.set_content_type(facts.properties.content_type.clone())
			.set_content_encoding(facts.properties.content_encoding.clone())
			.set_content_disposition(facts.properties.content_disposition.clone())
			.set_cache_control(facts.properties.cache_control.clone())
			.set_metadata(Some(facts.properties.metadata.clone()))
			.send(),
	)
	.await
	.map_err(|_| s3s::s3_error!(ServiceUnavailable))?;
	let result = match result {
		Ok(result) => result,
		Err(error) => {
			let code = error.code();
			if super::native_failure::definitive(&error, code, error.raw_response().map(|r| r.status().as_u16())) {
				let _ = settlement::rejected(service, attempt, lease.dispatch_token, super::native_failure::safe_code(&error, code)).await;
			}
			return Err(if code == Some("PreconditionFailed") {
				s3s::s3_error!(PreconditionFailed)
			} else {
				s3s::s3_error!(ServiceUnavailable)
			});
		}
	};
	let native_etag = result.e_tag.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let native_version = super::versions::native_identity(service, lease.operation, &source, &key, result.version_id, &native_etag, facts.size).await?;
	let copy = VerifiedReplica {
		verification_token: None,
		attempt,
		source: source.id,
		native_version,
		native_etag,
		config_generation: source.config,
		credential_generation: source.credential,
	};
	state::completed(service, &lease, &facts, &copy).await?;
	settlement::ready(service, lease.operation).await?;
	Ok(copy)
}
