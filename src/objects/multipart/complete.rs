use super::{
	super::{
		ObjectService,
		model::{MutationReceipt, unavailable},
		state as object_state,
	},
	complete_state::{self, Target},
	manifest, state,
};
use crate::state::types::Lease;
use aws_sdk_s3::error::ProvideErrorMetadata;
use s3s::{S3Request, S3Result, dto::*};
use std::sync::Arc;
use uuid::Uuid;

pub async fn complete(service: Arc<ObjectService>, req: S3Request<CompleteMultipartUploadInput>, bucket: Uuid) -> S3Result<CompleteMultipartUploadOutput> {
	if req
		.headers
		.keys()
		.any(|h| h.as_str().starts_with("x-amz-server-side-encryption") || matches!(h.as_str(), "x-amz-request-payer" | "x-amz-expected-bucket-owner"))
	{
		return Err(s3s::s3_error!(NotImplemented));
	}
	let _slot = service.requests.clone().try_acquire_owned().map_err(|_| s3s::s3_error!(SlowDown))?;
	let manifest = manifest::load(&service, &req, bucket).await?;
	if req.input.mpu_object_size.is_some_and(|v| v != manifest.size()) {
		return Err(s3s::s3_error!(InvalidRequest));
	}
	if let Some(operation) = manifest.operation {
		if let Some(receipt) = complete_state::receipt(&service, operation).await? {
			return output(&service, receipt, &req.input).await;
		}
		return Err(s3s::s3_error!(OperationAborted));
	}
	if req.input.mpu_object_size.is_some_and(|v| v != manifest.size()) {
		return Err(s3s::s3_error!(InvalidRequest));
	}
	super::super::capabilities::history_for_write(&service, bucket).await?;
	for (needed, feature) in [(req.input.if_match.is_some(), "if_match"), (req.input.if_none_match.is_some(), "if_none_match")] {
		if needed {
			super::super::capabilities::require(&service, bucket, feature, "CompleteMultipartUpload", "functional_positive_negative").await?;
		}
	}
	let lease = object_state::prepare(&service, bucket, &req.input.key, manifest.digest.clone().try_into().map_err(unavailable)?).await?;
	let _renewal = object_state::renew(service.clone(), lease.clone());
	let authorization = state::authorization(&req)?;
	if let Err(e) = super::super::client_auth::bind(&service, lease.operation, &authorization).await {
		let _ = object_state::failed(&service, &lease).await;
		return Err(e);
	}
	let input = Arc::new(PutObjectInput {
		bucket: req.input.bucket.clone(),
		key: req.input.key.clone(),
		if_match: req.input.if_match.clone(),
		if_none_match: req.input.if_none_match.clone(),
		..Default::default()
	});
	let sources = service.registry.sources(&service, bucket).await?;
	let mut targets = Vec::new();
	for source in sources.into_iter().filter(|s| manifest.anchors.contains(&s.id)) {
		if let Ok((upload, parts)) = manifest::mapped_parts(&service, &manifest, &source, &req.input.key).await {
			targets.push(Target {
				source,
				native_upload: upload,
				parts,
				conditions: Default::default(),
				attempt: Uuid::nil(),
				checksum: manifest.checksum.clone(),
			});
		}
	}
	if targets.is_empty() {
		let _ = object_state::failed(&service, &lease).await;
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	if let Err(e) = complete_state::begin(&service, &req, &manifest, &lease, &mut targets).await {
		let _ = object_state::failed(&service, &lease).await;
		return Err(e);
	}
	let manifest = Arc::new(manifest);
	let (sender, mut receiver) = tokio::sync::mpsc::channel(targets.len());
	for mut target in targets {
		let worker = service.clone();
		let sender = sender.clone();
		let lease = lease.clone();
		let key = req.input.key.clone();
		let input = input.clone();
		let manifest = manifest.clone();
		service
			.spawn_native(async move {
				let preflight = tokio::time::timeout(std::time::Duration::from_secs(5), async {
					target.conditions = super::super::conditions::put(&worker, &lease, &target.source, &input).await?;
					manifest::native_parts(&worker, &manifest, &target.source, &key).await?;
					let conditions = serde_json::to_value(&target.conditions).map_err(unavailable)?;
					let changed = worker.pools.foreground.get().await.map_err(unavailable)?.execute(
						"UPDATE mutation_attempt SET expected_native_state=jsonb_set(expected_native_state,'{targetConditions}',$3) WHERE id=$1 AND dispatch_token=$2 AND request_phase='publish_armed' AND worker_owner=$4 AND worker_lease_until>clock_timestamp()",
						&[&target.attempt,&lease.dispatch_token,&conditions,&worker.instance]).await.map_err(unavailable)?;
					if changed != 1 { return Err(s3s::s3_error!(OperationAborted)); }
					Ok::<_,s3s::S3Error>(())
				}).await.unwrap_or_else(|_| Err(s3s::s3_error!(ServiceUnavailable)));
				let result = match preflight {
					Ok(()) => async {
						publish(&worker, &lease, &key, &target).await?;
						let (facts,copy,claim)=super::complete_verify::finalize(&worker,lease.operation,target.attempt,&target.source,&key).await?;
						object_state::completed(&worker,&lease,&facts,&copy).await?;
						super::super::settlement::ready(&worker,lease.operation).await?;
						complete_state::sync_session(&worker,lease.operation).await?;
						Ok((facts,copy,claim))
					}.await,
					Err(error) => {
						let _ = complete_state::reject_unused(&worker, target.attempt, lease.dispatch_token).await;
						Err(error)
					}
				};
				let _ = sender.send(result).await;
			})
			.await;
	}
	drop(sender);
	let mut failure = None;
	while let Some(result) = receiver.recv().await {
		let (facts, copy, _claim) = match result {
			Ok(verified) => verified,
			Err(e) => {
				failure = Some(e);
				continue;
			}
		};
		let outcome = async {
			let receipt = object_state::commit_verified(&service, &lease, &facts, &copy).await?;
			complete_state::sync_session(&service, lease.operation).await?;
			super::super::settlement::ready(&service, lease.operation).await?;
			Ok::<_, s3s::S3Error>(receipt)
		}
		.await;
		match outcome {
			Ok(receipt) => return output(&service, receipt, &req.input).await,
			Err(e) => failure = Some(e),
		}
	}
	// A timed-out Complete may still have applied. Its dispatch continues to
	// fence successors until a terminal native receipt, never just equal HEAD.
	let _ = crate::state::operations::mark_indeterminate(&service.pools.foreground, &lease).await;
	Err(failure.unwrap_or_else(|| s3s::s3_error!(ServiceUnavailable)))
}

async fn publish(service: &ObjectService, lease: &Lease, key: &str, target: &Target) -> S3Result<()> {
	super::super::settlement::dispatch(service, target.attempt, lease.dispatch_token).await?;
	let request = target
		.source
		.native
		.client
		.complete_multipart_upload()
		.bucket(&target.source.native.descriptor.bucket)
		.key(key)
		.upload_id(&target.native_upload)
		.multipart_upload(
			aws_sdk_s3::types::CompletedMultipartUpload::builder()
				.set_parts(Some(target.parts.clone()))
				.build(),
		)
		.set_if_match(target.conditions.if_match.clone())
		.set_if_none_match(target.conditions.if_none_match.clone());
	let result = target
		.source
		.native
		.complete(super::super::checksum_native::complete(request, target.checksum.as_ref()))
		.await;
	let response = match result {
		Ok(r) => r,
		Err(e) => {
			if super::super::native_failure::definitive(&e, e.code(), e.raw_response().map(|r| r.status().as_u16())) {
				super::super::settlement::rejected(service, target.attempt, lease.dispatch_token, e.code().unwrap_or("NativeRejected")).await?;
			}
			return Err(match e.code() {
				Some("PreconditionFailed") => s3s::s3_error!(PreconditionFailed),
				Some("AccessDenied") => s3s::s3_error!(AccessDenied),
				_ => s3s::s3_error!(ServiceUnavailable),
			});
		}
	};
	let etag = response.e_tag.clone().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let native_checksum = super::super::checksum_native::complete_receipt(&response, target.checksum.as_ref().map(|v| &v.contract))
		.map(serde_json::to_value)
		.transpose()
		.map_err(unavailable)?;
	let receipt = serde_json::json!({"multipartTransport":{"nativeEtag":etag,"nativeVersion":response.version_id}});
	crate::state::native_receipts::record(
		&service.pools.foreground,
		target.attempt,
		lease.operation,
		target.source.id,
		"multipart_transport",
		&serde_json::json!({"receipt":receipt,"nativeChecksum":native_checksum}),
	)
	.await
	.map_err(unavailable)?;
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	if !crate::state::native_receipts::finalize_transport(&tx, target.attempt, lease.operation, lease.dispatch_token, &receipt, &native_checksum)
		.await
		.map_err(unavailable)?
	{
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	tx.execute("UPDATE hydra.native_response_receipt SET restored_generation=current_setting('hydra.projection_generation')::bigint WHERE attempt_id=$1 AND stage='multipart_transport'", &[&target.attempt]).await.map_err(unavailable)?;
	state::commit_operation(service, tx, lease.operation).await
}

async fn output(service: &ObjectService, receipt: MutationReceipt, input: &CompleteMultipartUploadInput) -> S3Result<CompleteMultipartUploadOutput> {
	let mut output = CompleteMultipartUploadOutput {
		bucket: Some(input.bucket.clone()),
		key: Some(input.key.clone()),
		e_tag: Some(ETag::Strong(receipt.etag.trim_matches('"').into())),
		version_id: receipt.version_id,
		..Default::default()
	};
	if let Some(value) = super::super::checksum::load(service, receipt.revision).await? {
		use super::super::checksum::Fields;
		output.set_checksum(&value);
		output.checksum_type = Some(ChecksumType::from(value.contract.kind.wire().to_owned()));
	}
	Ok(output)
}

/// Called by the generic per-Key resolver after it takes the expired lease.
/// Recovery has a native receipt, not permission to send Complete a second time.
pub async fn recover(service: &Arc<ObjectService>, lease: &Lease, attempt: Uuid, source: &super::super::registry::Source) -> S3Result<()> {
	let key = String::from_utf8(lease.key.clone()).map_err(unavailable)?;
	let (facts, copy, _claim) = super::complete_verify::finalize(service, lease.operation, attempt, source, &key).await?;
	object_state::completed(service, lease, &facts, &copy).await?;
	service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.execute(
			"UPDATE operation SET state='prepared' WHERE id=$1 AND state='indeterminate'",
			&[&lease.operation],
		)
		.await
		.map_err(unavailable)?;
	object_state::commit_verified(service, lease, &facts, &copy).await?;
	complete_state::sync_session(service, lease.operation).await
}

pub async fn pending(service: &Arc<ObjectService>) -> S3Result<()> {
	super::complete_reaper::pending(service).await?;
	let db = service.pools.background.get().await.map_err(unavailable)?;
	let sessions=db.query("SELECT u.completion_operation_id FROM multipart_upload u JOIN operation o ON o.id=u.completion_operation_id WHERE hydra_mpu_owned(u.logical_upload_id,true) AND u.state IN ('completing','completed') AND (u.state='completing' AND o.result_revision_id IS NOT NULL OR EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=o.id AND m.expected_native_state ? 'clientMultipart' AND m.request_phase='publish_dispatched' AND m.native_result ? 'multipartTransport' AND m.verify_after<=clock_timestamp() AND (m.verify_until IS NULL OR m.verify_until<=clock_timestamp()))) ORDER BY u.last_activity_at LIMIT 4",&[]).await.map_err(unavailable)?;
	drop(db);
	for row in sessions {
		let operation: Uuid = row.get(0);
		if complete_state::sync_session(service, operation).await.is_err() {
			continue;
		}
		let db = service.pools.background.get().await.map_err(unavailable)?;
		let copies=db.query("SELECT m.id,m.source_id,o.bucket_id,o.key_bytes,m.config_generation,m.credential_generation,m.dispatch_token FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE m.operation_id=$1 AND o.result_revision_id IS NOT NULL AND m.request_phase='publish_dispatched' AND m.native_result ? 'multipartTransport' AND m.verify_after<=clock_timestamp() AND (m.verify_until IS NULL OR m.verify_until<=clock_timestamp()) ORDER BY m.verify_after,m.updated_at LIMIT 4",&[&operation]).await.map_err(unavailable)?;
		drop(db);
		for row in copies {
			let Ok(slot) = service.requests.clone().try_acquire_owned() else { break };
			let attempt: Uuid = row.get(0);
			let Ok(claim) = super::verification_claim::acquire(service, attempt).await else {
				continue;
			};
			let worker = service.clone();
			service
				.spawn_native(async move {
					let _slot = slot;
					if settle_copy(&worker, operation, row, claim).await.is_err() {
						eprintln!("multipart_copy_verification_pending");
					}
				})
				.await;
		}
	}
	Ok(())
}

async fn settle_copy(service: &ObjectService, operation: Uuid, row: tokio_postgres::Row, claim: super::verification_claim::Claim) -> S3Result<()> {
	let attempt: Uuid = row.get(0);
	let source_id: Uuid = row.get(1);
	let bucket: Uuid = row.get(2);
	let key = String::from_utf8(row.get(3)).map_err(unavailable)?;
	let source = service
		.registry
		.sources(service, bucket)
		.await?
		.into_iter()
		.find(|s| s.id == source_id && s.config == row.get::<_, i64>(4) && s.credential == row.get::<_, i64>(5))
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let (facts, copy, _claim) = super::complete_verify::finalize_claimed(service, operation, attempt, &source, &key, claim).await?;
	let token: i64 = row.get(6);
	let lease = Lease {
		operation,
		bucket,
		key: key.into_bytes(),
		owner: service.instance,
		token,
		dispatch_token: token,
	};
	object_state::completed(service, &lease, &facts, &copy).await?;
	super::super::settlement::ready(service, operation).await?;
	complete_state::sync_session(service, operation).await
}
