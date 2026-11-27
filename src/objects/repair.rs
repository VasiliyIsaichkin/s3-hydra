use super::{ObjectService, conditions::TargetConditions, fanout::FanoutWrite, get, integrity::Integrity, model::unavailable, repair_state, state};
use base64::{Engine, engine::general_purpose::STANDARD};
use s3s::{S3Result, dto::PutObjectInput};
use std::sync::Arc;

pub async fn pending(service: &Arc<ObjectService>) -> S3Result<()> {
	if !service.management.recovery.permits_native_background() {
		return Ok(());
	}
	let Some(_admission) = service.management.lifecycle.admit() else {
		return Ok(());
	};
	let Some(job) = repair_state::claim(service).await? else {
		return Ok(());
	};
	let prepared = repair_state::prepare(service, &job).await;
	let result = match prepared {
		Ok(Some(prepared)) => {
			let _pulse = repair_state::pulse(service.clone(), job.clone(), prepared.lease.clone());
			let result = if matches!(prepared.kind.as_str(), "delete" | "delete_version") {
				super::delete_state::restore(service.clone(), &prepared).await
			} else {
				copy(service.clone(), &prepared, &job).await
			};
			repair_state::release(service, &prepared.lease).await;
			result
		}
		Ok(None) => return Ok(()),
		Err(error) => Err(error),
	};
	if let Err(error) = result {
		if error.message() == Some("history_requires_enabled") {
			service
				.pools
				.background
				.get()
				.await
				.map_err(unavailable)?
				.execute(
					r#"UPDATE repair_job
			 SET state='blocked',blocked_reason='history_requires_enabled',blocked_at=clock_timestamp(),
			 blocked_context='{"operation":"GetBucketVersioning","requiredMode":"enabled"}',lease_owner=NULL,lease_until=NULL
			 WHERE id=$1 AND lease_owner=$2 AND lease_token=$3 AND state='leased' AND lease_until>clock_timestamp()"#,
					&[&job.id, &job.owner, &job.token],
				)
				.await
				.map_err(unavailable)?;
			return Ok(());
		}
		if error.code() == &s3s::S3ErrorCode::AccessDenied {
			let context = match error.message() {
				Some("permissions_delete" | "protection_delete") => {
					serde_json::json!({"operation":"DeleteObject","feature":"basic","level":"functional_positive"})
				}
				Some("permissions_exact_delete" | "protection_exact_delete") => {
					serde_json::json!({"operation":"Versioning","feature":"exact_delete","level":"functional_positive_negative"})
				}
				Some("permissions_complete_if_match") => {
					serde_json::json!({"operation":"CompleteMultipartUpload","feature":"if_match","level":"functional_positive_negative"})
				}
				Some("permissions_complete_if_none_match") => {
					serde_json::json!({"operation":"CompleteMultipartUpload","feature":"if_none_match","level":"functional_positive_negative"})
				}
				Some("permissions_multipart") => {
					serde_json::json!({"operation":"Multipart","feature":"parallel_parts_list_complete_abort","level":"functional_positive"})
				}
				_ => serde_json::json!({"operation":"PutGetHead","feature":"basic","level":"functional_positive"}),
			};
			let reason = if error.message().is_some_and(|m| m.starts_with("protection_")) {
				"protection"
			} else {
				"permissions"
			};
			service
				.pools
				.background
				.get()
				.await
				.map_err(unavailable)?
				.execute(
					r#"UPDATE repair_job SET state='blocked',blocked_reason=$5,
				   blocked_at=clock_timestamp(),blocked_context=$4,lease_owner=NULL,lease_until=NULL
				   WHERE id=$1 AND lease_owner=$2 AND lease_token=$3 AND state='leased'
				     AND lease_until>clock_timestamp()"#,
					&[&job.id, &job.owner, &job.token, &context, &reason],
				)
				.await
				.map_err(unavailable)?;
			return Ok(());
		}
		let reason = error
			.message()
			.filter(|stage| {
				matches!(
					*stage,
					"read_plan"
						| "source_configuration"
						| "destination_head"
						| "condition_capability"
						| "staging_capability"
						| "open_copy" | "attempt"
						| "publish"
				)
			})
			.unwrap_or("prepare_or_budget");
		if let Ok(db) = service.pools.background.get().await {
			let _ = db
				.execute(
					"UPDATE repair_job SET blocked_reason=$4 WHERE id=$1 AND lease_owner=$2 AND lease_token=$3 AND state='leased'",
					&[&job.id, &job.owner, &job.token, &reason],
				)
				.await;
		}
		let exponential = 250i64.saturating_mul(1i64 << job.attempt.min(7));
		let jitter = i64::from(job.id.as_bytes()[0]);
		let provider_delay = error
			.message()
			.and_then(|m| m.strip_prefix("retry_after_ms:"))
			.and_then(|v| v.parse::<i64>().ok())
			.filter(|v| (0..=86_400_000).contains(v))
			.unwrap_or(0);
		let _ = crate::state::jobs::retry(&service.pools.background, &job, (exponential + jitter).max(provider_delay)).await;
	}
	Ok(())
}

fn at<T>(result: S3Result<T>, stage: &'static str) -> S3Result<T> {
	result.map_err(|mut error| {
		error.set_message(stage);
		error
	})
}

async fn copy(service: Arc<ObjectService>, prepared: &repair_state::Prepared, job: &crate::state::types::JobLease) -> S3Result<()> {
	let lease = &prepared.lease;
	let key = std::str::from_utf8(&lease.key).map_err(unavailable)?;
	let mut plan = at(get::revision(&service, lease.bucket, key, prepared.revision).await, "read_plan")?;
	// OFF may have independently reverified the sole payload with foreign metadata.
	// Copy the known bytes and restore PG properties; the full SHA-256 stays mandatory.
	if prepared.observation_scope.is_some() {
		plan.verify_metadata = false;
	}
	if (!prepared.current || plan.version_id.as_deref().is_some_and(|v| v != "null"))
		&& super::version_mode::resolve(&service, lease.bucket).await? != super::version_mode::Mode::Enabled
	{
		return Err(s3s::s3_error!(NotImplemented, "history_requires_enabled"));
	}
	if plan.revision != prepared.revision {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let source = at(service.registry.sources(&service, lease.bucket).await, "source_configuration")?
		.into_iter()
		.find(|s| s.id == prepared.destination)
		.ok_or_else(|| s3s::s3_error!(OperationAborted))?;
	super::repair_permissions::ensure(&service, lease.operation, &source).await?;
	let head = source
		.native
		.client
		.head_object()
		.bucket(&source.native.descriptor.bucket)
		.key(key)
		.send()
		.await;
	if prepared.selection
		&& let Ok(head) = &head
		&& super::selection::current(&service, prepared, job, &source, head).await?
	{
		return Ok(());
	}
	let conditions = match head {
		Ok(head) => TargetConditions {
			if_match: Some(head.e_tag.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?),
			if_none_match: None,
		},
		Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 404) => TargetConditions {
			if_match: None,
			if_none_match: Some("*".into()),
		},
		Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 403) => return Err(s3s::s3_error!(AccessDenied)),
		Err(e)
			if e.raw_response()
				.is_some_and(|r| r.status().as_u16() == 429 || r.headers().get("retry-after").is_some()) =>
		{
			let delay = super::repair_retry::after(e.raw_response().and_then(|r| r.headers().get("retry-after")), time::OffsetDateTime::now_utc());
			return Err(s3s::s3_error!(SlowDown, "retry_after_ms:{delay}"));
		}
		Err(_) => return at(Err(s3s::s3_error!(ServiceUnavailable)), "destination_head"),
	};
	let small = plan.size <= service.small_threshold as i64;
	let operation = if small { "PutObject" } else { "CompleteMultipartUpload" };
	at(
		super::capabilities::require(
			&service,
			lease.bucket,
			if conditions.if_match.is_some() { "if_match" } else { "if_none_match" },
			operation,
			"functional_positive_negative",
		)
		.await,
		"condition_capability",
	)?;
	if !small {
		at(
			super::capabilities::require(&service, lease.bucket, "staging_preserves_current", "Multipart", "functional_positive_negative").await,
			"staging_capability",
		)?;
	}
	let size = if small {
		plan.size.max(1) as usize
	} else {
		super::fanout_stream::budget(1, service.queue_chunks, service.chunk_bytes).ok_or_else(|| s3s::s3_error!(SlowDown))?
	};
	if size + 2 * 1048576 > service.memory_bytes {
		return Err(s3s::s3_error!(SlowDown));
	}
	let credits = tokio::time::timeout(std::time::Duration::from_secs(5), service.memory.clone().acquire_many_owned(size as u32))
		.await
		.map_err(|_| s3s::s3_error!(SlowDown))?
		.map_err(unavailable)?;
	// Internal repair restores PG properties and validates the complete PG SHA256;
	// changed native metadata is not a reason to discard surviving known bytes.
	plan.verify_metadata = false;
	let body = match get::open(service.clone(), &plan, false).await {
		Ok(body) => body,
		Err(error) => {
			if prepared.current {
				super::repair_payload::recheck(&service, &plan, lease.operation).await?;
			}
			return at(Err(error), "open_copy");
		}
	};
	let slot = service.requests.clone().try_acquire_owned().map_err(|_| s3s::s3_error!(SlowDown))?;
	let input = PutObjectInput {
		bucket: lease.bucket.to_string(),
		key: key.into(),
		content_length: Some(plan.size),
		body,
		checksum_sha256: Some(STANDARD.encode(&plan.sha)),
		..Default::default()
	};
	let integrity = Integrity::new(&input, Vec::new())?;
	let attempt = at(
		state::attempt_scoped(&service, lease, &source, prepared.observation_scope, Some(job)).await,
		"attempt",
	)?;
	let write = FanoutWrite {
		staged: false,
		target_revision: Some(prepared.revision),
		lease: lease.clone(),
		sources: vec![source],
		first_attempt: attempt,
		first_conditions: conditions,
		input,
		properties: plan.properties,
		integrity,
		trailing: None,
		credits,
		slot,
	};
	let result = if small {
		super::fanout::small(service.clone(), write).await
	} else {
		super::fanout_stream::large(service.clone(), write).await
	};

	if result.is_err() {
		// The fan-out response is deliberately generic. Only a terminal native
		// receipt of this exact attempt can prove a permission rejection.
		let denied = service
			.pools
			.background
			.get()
			.await
			.map_err(unavailable)?
			.query_opt(
				r#"SELECT native_upload_id IS NOT NULL,
			              expected_native_state->'targetConditions'->>'if_match' IS NOT NULL
			   FROM mutation_attempt WHERE id=$1 AND dispatch_token=$2
			       AND request_phase IN ('rejected','aborted')
			       AND native_result->>'error' IN ('AccessDenied','InvalidAccessKeyId','SignatureDoesNotMatch')
			   "#,
				&[&attempt, &lease.token],
			)
			.await
			.map_err(unavailable)?;

		if let Some(denied) = denied {
			let mut error = s3s::s3_error!(AccessDenied);
			if !small {
				error.set_message(if !denied.get::<_, bool>(0) {
					"permissions_multipart"
				} else if denied.get::<_, bool>(1) {
					"permissions_complete_if_match"
				} else {
					"permissions_complete_if_none_match"
				});
			}
			return Err(error);
		}
	}

	at(result, "publish")?;
	Ok(())
}
