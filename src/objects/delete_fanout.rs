use super::{
	ObjectService, conditions,
	delete_state::{self, Receipt},
	model::unavailable,
	registry::Source,
	settlement, state,
};
use crate::state::types::Lease;
use aws_sdk_s3::error::ProvideErrorMetadata;
use s3s::{S3Result, dto::PutObjectInput};
use std::sync::Arc;
use uuid::Uuid;

pub async fn run(
	service: Arc<ObjectService>,
	lease: &Lease,
	sources: Vec<Source>,
	matched: Option<s3s::dto::ETagCondition>,
	slot: tokio::sync::OwnedSemaphorePermit,
) -> S3Result<()> {
	let slot = Arc::new(slot);
	let mut publications = Vec::new();
	let mut allowed = Vec::new();
	let target = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one("SELECT policy_context->>'targetRevision' FROM operation WHERE id=$1", &[&lease.operation])
		.await
		.map_err(unavailable)?
		.get::<_, Option<String>>(0)
		.map(|v| Uuid::parse_str(&v).map_err(unavailable))
		.transpose()?;
	for source in sources {
		if let Some(target) = target {
			let mapped = service
				.pools
				.foreground
				.get()
				.await
				.map_err(unavailable)?
				.query_opt(
					"SELECT native_version_id FROM replica_state WHERE revision_id=$1 AND source_id=$2 AND (native_version_id IS NOT NULL OR delete_outcome='absent')",
					&[&target, &source.id],
				)
				.await
				.map_err(unavailable)?;
			if mapped.is_none() {
				continue;
			}
			allowed.push((source, conditions::TargetConditions::default()));
			continue;
		}
		let condition = conditions::put(
			&service,
			lease,
			&source,
			&PutObjectInput {
				if_match: matched.clone(),
				..Default::default()
			},
		)
		.await;
		let condition = match condition {
			Ok(condition) => condition,
			Err(error) => {
				let _ = state::failed(&service, lease).await;
				return Err(error);
			}
		};
		if condition.if_match.is_some()
			&& let Err(error) = super::capabilities::require(&service, lease.bucket, "if_match", "DeleteObject", "functional_positive_negative").await
		{
			let _ = state::failed(&service, lease).await;
			return Err(error);
		}
		allowed.push((source, condition));
	}
	for (source, condition) in allowed {
		let attempt = state::attempt(&service, lease, &source).await?;
		if let Some(target) = target {
			super::version_targets::prepare(&service, attempt, target, source.id).await?;
		}
		state::phase(&service, attempt, "publish_armed", None).await?;
		publications.push((source, attempt, condition.if_match));
	}
	let (tx, mut rx) = tokio::sync::mpsc::channel(publications.len().max(1));
	for (source, attempt, matched) in publications {
		let sender = tx.clone();
		let worker = service.clone();
		let lease = lease.clone();
		let guard = slot.clone();
		service
			.spawn_native(async move {
				let _guard = guard;
				let result = publish(&worker, &lease, &source, attempt, matched).await;
				let _ = sender.send(result).await;
			})
			.await;
	}
	drop(tx);
	let mut denied = false;
	let mut other_failure = false;
	while let Some(result) = rx.recv().await {
		match result {
			Ok(copy) => {
				delete_state::commit(&service, lease, &copy).await?;
				delete_state::ready(&service, lease.operation).await?;
				return Ok(());
			}
			Err(e) if e.code() == &s3s::S3ErrorCode::AccessDenied => denied = true,
			Err(_) => other_failure = true,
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
			&[&lease.operation],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	if pending {
		let _ = crate::state::operations::mark_indeterminate(&service.pools.foreground, lease).await;
	} else {
		let _ = state::failed(&service, lease).await;
	}
	if denied && !other_failure && !pending {
		return Err(s3s::s3_error!(AccessDenied));
	}
	Err(s3s::s3_error!(ServiceUnavailable))
}

pub async fn publish(service: &ObjectService, lease: &Lease, source: &Source, attempt: Uuid, matched: Option<String>) -> S3Result<Receipt> {
	let key = std::str::from_utf8(&lease.key).map_err(unavailable)?;
	let expected: serde_json::Value = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one("SELECT expected_native_state||jsonb_build_object('targetKind',(SELECT kind FROM object_revision WHERE id=(expected_native_state->>'targetRevision')::uuid)) FROM mutation_attempt WHERE id=$1", &[&attempt])
		.await
		.map_err(unavailable)?
		.get(0);
	if expected["targetKind"] == "delete" && expected["deleteVersions"].as_array().is_some_and(|v| v.iter().any(|v| v == "null")) {
		let supported:bool=service.pools.foreground.get().await.map_err(unavailable)?.query_one("SELECT EXISTS(SELECT 1 FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND operation='DeleteObjects' AND feature='null_version_delete' AND state='supported' AND evidence_level='functional_positive_negative')", &[&source.id,&source.config,&source.credential]).await.map_err(unavailable)?.get(0);
		if !supported {
			settlement::rejected(service, attempt, lease.token, "NullVersionDeleteUnverified").await?;
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
	}
	settlement::dispatch(service, attempt, lease.token).await?;
	let versions: Vec<Option<String>> = match expected.get("deleteVersions") {
		Some(versions) => serde_json::from_value::<Vec<String>>(versions.clone())
			.map_err(unavailable)?
			.into_iter()
			.map(Some)
			.collect(),
		None => vec![expected["deleteVersion"].as_str().map(str::to_owned)],
	};
	let mut receipt = if expected["noNativeTarget"] == true {
		Some(Receipt {
			attempt,
			source: source.id,
			config: source.config,
			credential: source.credential,
			version: None,
			marker: false,
			absent: true,
		})
	} else {
		None
	};
	let mut persisted = false;
	for exact in versions {
		let result = if exact.as_deref() == Some("null") && expected["targetKind"] == "delete" {
			super::null_delete::publish(service, source, attempt, lease.token, key).await?
		} else {
			let result = source
				.native
				.client
				.delete_object()
				.bucket(&source.native.descriptor.bucket)
				.key(key)
				.set_version_id(exact.clone())
				.set_if_match(matched.clone())
				.send()
				.await;
			match result {
				Ok(result) => result,
				Err(error) => {
					if matches!(error.code(), Some("AccessDenied" | "InvalidRequest"))
						&& error.raw_response().is_some_and(|r| (400..500).contains(&r.status().as_u16()))
						&& super::delete_protection::confirmed(source, key, exact.as_deref()).await
					{
						settlement::rejected(service, attempt, lease.token, "ObjectProtected").await?;
						return Err(s3s::s3_error!(
							AccessDenied,
							"{}",
							if exact.is_some() { "protection_exact_delete" } else { "protection_delete" }
						));
					}
					if super::native_failure::definitive(&error, error.code(), error.raw_response().map(|r| r.status().as_u16())) {
						settlement::rejected(service, attempt, lease.token, super::native_failure::safe_code(&error, error.code())).await?;
					}
					if error.raw_response().is_some_and(|r| r.status().as_u16() == 403) {
						return Err(s3s::s3_error!(
							AccessDenied,
							"{}",
							if exact.is_some() { "permissions_exact_delete" } else { "permissions_delete" }
						));
					}
					return Err(s3s::s3_error!(ServiceUnavailable));
				}
			}
		};
		if let Some(version) = exact.as_deref() {
			super::version_targets::confirmed(service, attempt, lease.token, version).await?;
		}
		let ordinary = exact.is_none();
		let mut copy = Receipt {
			attempt,
			source: source.id,
			config: source.config,
			credential: source.credential,
			version: result.version_id.or(exact),
			marker: result.delete_marker.unwrap_or(false),
			absent: false,
		};
		if ordinary {
			delete_state::completed(service, lease, &copy).await?;
			persisted = true;
			super::delete_confirmation::confirm(service, source, lease.operation, key, &mut copy).await?;
			super::delete_confirmation::record(service, &copy).await?;
		}
		receipt = Some(copy);
	}
	let receipt = receipt.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	if !persisted {
		delete_state::completed(service, lease, &receipt).await?;
	}
	delete_state::ready(service, lease.operation).await?;
	Ok(receipt)
}
