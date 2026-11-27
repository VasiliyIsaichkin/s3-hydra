use super::{ObjectService, model::unavailable, state};
use s3s::{S3Request, S3Result, dto::*};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

pub async fn delete(
	service: Arc<ObjectService>,
	bucket: Uuid,
	input: DeleteObjectInput,
	authorization: Option<super::client_auth::Authorization>,
) -> S3Result<DeleteObjectOutput> {
	delete_inner(service, bucket, input, authorization, true).await
}

pub(super) async fn delete_inner(
	service: Arc<ObjectService>,
	bucket: Uuid,
	input: DeleteObjectInput,
	authorization: Option<super::client_auth::Authorization>,
	wait: bool,
) -> S3Result<DeleteObjectOutput> {
	if input.if_match_last_modified_time.is_some() || input.if_match_size.is_some() || input.bypass_governance_retention.is_some() || input.mfa.is_some() {
		return Err(s3s::s3_error!(NotImplemented));
	}
	if input.version_id.is_some() {
		let mode = super::capabilities::history_for_write(&service, bucket).await?;
		return super::version_delete::delete(service, bucket, input, mode, authorization).await;
	}
	let _slot = super::read_admission::acquire(&service.requests, if wait { service.read_waiters.as_ref() } else { None }).await?;
	super::capabilities::history_for_write(&service, bucket).await?;
	let sources = service.registry.sources(&service, bucket).await?;
	let digest =
		Sha256::digest(serde_json::to_vec(&("delete", bucket, &input.key, input.if_match.as_ref().map(|e| format!("{e:?}")))).map_err(unavailable)?).into();
	let lease = state::prepare_kind(&service, bucket, &input.key, digest, crate::state::types::OperationKind::Delete).await?;
	let _renewal = state::renew(service.clone(), lease.clone());
	if let Some(authorization) = &authorization
		&& let Err(error) = super::client_auth::bind(&service, lease.operation, authorization).await
	{
		let _ = state::failed(&service, &lease).await;
		return Err(error);
	}
	super::delete_fanout::run(service.clone(), &lease, sources, input.if_match, _slot).await?;
	let version = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one(
			"SELECT v.wire_version_id FROM operation o LEFT JOIN object_version v ON v.revision_id=o.result_revision_id AND v.removed_at IS NULL WHERE o.id=$1",
			&[&lease.operation],
		)
		.await
		.map_err(unavailable)?
		.get::<_, Option<String>>(0);
	Ok(DeleteObjectOutput {
		delete_marker: version.as_ref().map(|_| true),
		version_id: version,
		..Default::default()
	})
}

pub async fn batch(service: Arc<ObjectService>, req: S3Request<DeleteObjectsInput>) -> S3Result<DeleteObjectsOutput> {
	let bucket = crate::s3::auth::bucket(&service.pools.foreground, &req.input.bucket).await?;
	let access = &req.credentials.as_ref().ok_or_else(|| s3s::s3_error!(AccessDenied))?.access_key;
	if req.input.delete.objects.len() > 1000 {
		return Err(s3s::s3_error!(MalformedXML));
	}
	let mut deleted = Vec::new();
	let mut errors = Vec::new();
	for object in req.input.delete.objects {
		let permission = if object.version_id.is_some() { "delete_version" } else { "delete_object" };
		let grant = crate::management::keys::authorize_identity_with_pool(&service.management, &service.pools.foreground, access, bucket, permission)
			.await
			.map_err(crate::s3::auth::error);
		let result = match grant {
			Ok((material, _)) => {
				delete_inner(
					service.clone(),
					bucket,
					DeleteObjectInput {
						bucket: req.input.bucket.clone(),
						key: object.key.clone(),
						version_id: object.version_id.clone(),
						..Default::default()
					},
					Some(super::client_auth::Authorization {
						material,
						checks: vec![super::client_auth::Permission {
							bucket,
							operation: permission.to_owned(),
						}],
					}),
					false, // Batch must not accumulate one queue timeout per item.
				)
				.await
			}
			Err(e) => Err(e),
		};
		match result {
			Ok(output) => {
				if req.input.delete.quiet != Some(true) {
					deleted.push(DeletedObject {
						key: Some(object.key),
						version_id: object.version_id,
						delete_marker: output.delete_marker,
						delete_marker_version_id: output.version_id,
					});
				}
			}
			Err(error) => errors.push(Error {
				key: Some(object.key),
				version_id: object.version_id,
				code: Some(error.code().as_str().into()),
				message: Some("Операция не выполнена".into()),
			}),
		}
	}
	Ok(DeleteObjectsOutput {
		deleted: Some(deleted),
		errors: Some(errors),
		..Default::default()
	})
}
