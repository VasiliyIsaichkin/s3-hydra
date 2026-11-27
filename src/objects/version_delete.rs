use super::{ObjectService, model::unavailable, state};
use crate::state::types::OperationKind;
use s3s::{S3Result, dto::*};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

pub async fn delete(
	service: Arc<ObjectService>,
	bucket: Uuid,
	mut input: DeleteObjectInput,
	mode: super::version_mode::Mode,
	authorization: Option<super::client_auth::Authorization>,
) -> S3Result<DeleteObjectOutput> {
	let version = input.version_id.as_deref().ok_or_else(|| s3s::s3_error!(InvalidArgument))?;
	if version != "null" {
		Uuid::parse_str(version)
			.ok()
			.filter(|id| id.to_string() == version)
			.ok_or_else(|| s3s::s3_error!(NoSuchVersion))?;
		super::capabilities::require(&service, bucket, "exact_delete", "Versioning", "functional_positive_negative").await?;
	}
	let db = service.pools.foreground.get().await.map_err(unavailable)?;
	let row = db
		.query_opt(
			r#"SELECT v.revision_id,v.removed_at IS NOT NULL,r.kind,r.logical_etag
	 FROM object_version v JOIN object_revision r ON r.id=v.revision_id
	 WHERE v.bucket_id=$1 AND v.key_bytes=$2 AND v.wire_version_id=$3
	 ORDER BY v.removed_at NULLS FIRST,COALESCE(v.history_order,r.logical_order) DESC LIMIT 1"#,
			&[&bucket, &input.key.as_bytes(), &version],
		)
		.await
		.map_err(unavailable)?
		.ok_or_else(|| s3s::s3_error!(NoSuchVersion))?;
	let target: Uuid = row.get(0);
	let marker = row.get::<_, String>(2) == "delete";
	let output = DeleteObjectOutput {
		version_id: Some(version.to_owned()),
		delete_marker: marker.then_some(true),
		..Default::default()
	};
	if row.get::<_, bool>(1) {
		return Ok(output);
	}
	if let Some(condition) = &input.if_match {
		let etag = row.get::<_, Option<String>>(3).ok_or_else(|| s3s::s3_error!(PreconditionFailed))?;
		if !condition.matches_strong(&ETag::parse_http_header(etag.as_bytes()).map_err(unavailable)?) {
			return Err(s3s::s3_error!(PreconditionFailed));
		}
	}
	drop(db);
	if version == "null" && mode == super::version_mode::Mode::Never {
		// A never-enabled bucket has only its mutable current slot. Use the
		// ordinary deletion protocol, including its unknown-outcome quarantine.
		input.version_id = None;
		let mut output = Box::pin(super::delete::delete_inner(service, bucket, input, authorization, false)).await?;
		output.version_id = Some("null".to_owned());
		return Ok(output);
	}
	if version == "null" && marker {
		super::capabilities::require(&service, bucket, "null_version_delete", "DeleteObjects", "functional_positive_negative").await?;
	}
	let slot = service.requests.clone().try_acquire_owned().map_err(|_| s3s::s3_error!(SlowDown))?;
	let sources = service.registry.sources(&service, bucket).await?;
	let digest = Sha256::digest(serde_json::to_vec(&("delete_version", bucket, &input.key, version)).map_err(unavailable)?).into();
	let lease = state::prepare_kind(&service, bucket, &input.key, digest, OperationKind::DeleteVersion).await?;
	let _renewal = state::renew(service.clone(), lease.clone());
	// The lookup before prepare is only a candidate. A mutable null slot may
	// have been replaced while registry/PG work awaited the per-Key guard.
	let retained: bool = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM object_version WHERE revision_id=$1 AND bucket_id=$2 AND key_bytes=$3 AND wire_version_id=$4 AND removed_at IS NULL)",
			&[&target, &bucket, &input.key.as_bytes(), &version],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	if !retained {
		let _ = state::failed(&service, &lease).await;
		return Err(s3s::s3_error!(OperationAborted));
	}
	if let Some(authorization) = &authorization
		&& let Err(error) = super::client_auth::bind(&service, lease.operation, authorization).await
	{
		let _ = state::failed(&service, &lease).await;
		return Err(error);
	}
	service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.execute(
			"UPDATE operation SET policy_context=policy_context||jsonb_build_object('targetRevision',$2::text,'wireVersion',$3::text) WHERE id=$1 AND state='prepared'",
			&[&lease.operation, &target.to_string(), &version],
		)
		.await
		.map_err(unavailable)?;
	super::delete_fanout::run(service.clone(), &lease, sources, None, slot).await?;
	Ok(output)
}
