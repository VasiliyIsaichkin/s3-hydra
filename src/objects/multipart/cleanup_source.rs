use super::super::{ObjectService, model::unavailable, registry::Source};
use crate::sources::{Descriptor, Native};
use s3s::S3Result;
use secrecy::SecretString;
use std::sync::Arc;
use uuid::Uuid;

/// Cleanup is addressed by the saved physical identity, not the live binding or
/// its feature intersection. Current credentials may rotate within that profile.
pub async fn load(service: &ObjectService, upload: Uuid, source: Uuid, original_config: i64) -> S3Result<Source> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let projection = db.projection_generation().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let tx = db.transaction().await.map_err(unavailable)?;
	service.management.recovery.check(&*tx).await.map_err(unavailable)?;
	if !crate::replication::multipart_owner::permits(&*tx, upload, false).await.map_err(unavailable)? {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let row=tx.query_one(
		"SELECT c.endpoint,c.bucket_name,c.region,c.addressing_style,c.credential_id,c.config_generation,u.policy_context->'nativeSources'->$3::text FROM source_connection c CROSS JOIN multipart_upload u WHERE c.id=$1 AND u.logical_upload_id=$2 FOR SHARE OF c",
		&[&source,&upload,&source.to_string()]).await.map_err(unavailable)?;
	let descriptor = Descriptor {
		endpoint: row.get(0),
		bucket: row.get(1),
		region: row.get(2),
		path_style: row.get::<_, String>(3) == "path",
	};
	let credential_profile: Uuid = row.get(4);
	let config: i64 = row.get(5);
	if let Some(snapshot) = row.get::<_, Option<serde_json::Value>>(6) {
		let saved: Descriptor = serde_json::from_value(snapshot["descriptor"].clone()).map_err(unavailable)?;
		let saved_profile = snapshot["credentialProfile"].as_str().and_then(|id| Uuid::parse_str(id).ok());
		if url::Url::parse(&descriptor.endpoint).map_err(unavailable)? != url::Url::parse(&saved.endpoint).map_err(unavailable)?
			|| descriptor.bucket != saved.bucket
			|| saved_profile != Some(credential_profile)
		{
			return Err(s3s::s3_error!(OperationAborted));
		}
	} else if config != original_config {
		// Old sessions without a captured descriptor cannot infer past identity.
		return Err(s3s::s3_error!(OperationAborted));
	}
	let pair = crate::management::keys::reveal(&service.management, &tx, "credentials", credential_profile)
		.await
		.map_err(unavailable)?;
	let generation = pair["generation"]
		.as_str()
		.and_then(|v| v.parse::<i64>().ok())
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let origin = descriptor.tls_origin().ok_or_else(|| unavailable("InvalidEndpoint"))?;
	let ca = service
		.management
		.source_trust
		.iter()
		.find(|(o, _)| o == &origin)
		.map(|(_, pem)| pem.as_slice());
	let native = Native::new_data(
		&descriptor,
		pair["accessKeyId"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?,
		SecretString::from(pair["secretAccessKey"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?),
		ca,
	)
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)?;
	let native = native.controlled(
		service
			.management
			.backpressure
			.gate(source, projection, config, generation)
			.await
			.map_err(unavailable)?,
	);
	Ok(Source {
		id: source,
		projection,
		native: Arc::new(native),
		config,
		credential: generation,
	})
}
