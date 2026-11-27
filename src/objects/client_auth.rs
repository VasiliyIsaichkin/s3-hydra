use super::{ObjectService, model::unavailable};
use s3s::S3Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize)]
pub struct Authorization {
	pub material: Uuid,
	pub checks: Vec<Permission>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Permission {
	pub bucket: Uuid,
	pub operation: String,
}

pub async fn bind(service: &ObjectService, operation: Uuid, authorization: &Authorization) -> S3Result<()> {
	let context = serde_json::to_value(authorization).map_err(unavailable)?;
	let count = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.execute(
			"UPDATE operation SET policy_context=policy_context||jsonb_build_object('clientAuthorization',$2::jsonb) WHERE id=$1 AND state='prepared'",
			&[&operation, &context],
		)
		.await
		.map_err(unavailable)?;
	if count != 1 {
		return Err(s3s::s3_error!(OperationAborted));
	}
	Ok(())
}

pub async fn check(tx: &deadpool_postgres::Transaction<'_>, operation: Uuid) -> S3Result<()> {
	let row = tx
		.query_opt(
			"SELECT policy_context->'clientAuthorization' FROM operation WHERE id=$1 AND state='prepared'",
			&[&operation],
		)
		.await
		.map_err(unavailable)?;
	let Some(value) = row.and_then(|r| r.get::<_, Option<serde_json::Value>>(0)) else {
		// Imported operations and recovery of an acknowledged mutation are not a
		// fresh client write. Revocation does not cancel their durable obligations.
		return Ok(());
	};
	let authorization: Authorization = serde_json::from_value(value).map_err(unavailable)?;
	for permission in &authorization.checks {
		crate::management::keys::authorize_material(tx, authorization.material, permission.bucket, &permission.operation)
			.await
			.map_err(crate::s3::auth::error)?;
	}
	Ok(())
}
