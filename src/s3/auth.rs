use crate::objects::ObjectService;
use s3s::{
	S3Result,
	auth::{S3Auth, SecretKey},
};
use secrecy::ExposeSecret;
use std::sync::Arc;

pub struct Auth(pub Arc<ObjectService>);
pub struct Access(pub Arc<ObjectService>);

pub fn error(error: crate::management::ApiError) -> s3s::S3Error {
	if error.status >= 500 {
		s3s::s3_error!(ServiceUnavailable)
	} else {
		s3s::s3_error!(AccessDenied)
	}
}

pub async fn bucket(pool: &crate::state::database::Pool, name: &str) -> S3Result<uuid::Uuid> {
	pool.get()
		.await
		.map_err(|_| s3s::s3_error!(ServiceUnavailable))?
		.query_opt("SELECT id FROM virtual_bucket WHERE client_name=$1 AND NOT deleted", &[&name])
		.await
		.map_err(|_| s3s::s3_error!(ServiceUnavailable))?
		.map(|r| r.get(0))
		.ok_or_else(|| s3s::s3_error!(NoSuchBucket))
}

#[async_trait::async_trait]
impl s3s::access::S3Access for Access {
	async fn check(&self, context: &mut s3s::access::S3AccessContext<'_>) -> S3Result<()> {
		let credentials = context.credentials().ok_or_else(|| s3s::s3_error!(AccessDenied))?;
		let name = context.s3_op().name();
		if !self.0.management.is_writer()
			&& !matches!(
				name,
				"ListBuckets"
					| "HeadBucket" | "GetBucketLocation"
					| "ListObjects" | "ListObjectsV2"
					| "GetObject" | "HeadObject"
					| "ListParts" | "ListMultipartUploads"
					| "ListObjectVersions"
					| "GetBucketVersioning"
			) {
			return Err(s3s::s3_error!(ServiceUnavailable, "STANDBY_READ_ONLY"));
		}
		if matches!(name, "ListBuckets" | "CreateBucket" | "DeleteBucket") {
			return Ok(());
		}
		let version = context
			.uri()
			.query()
			.is_some_and(|q| url::form_urlencoded::parse(q.as_bytes()).any(|(k, _)| k == "versionId"));
		let operation = match name {
			"HeadBucket" | "GetBucketLocation" | "ListObjects" | "ListObjectsV2" => "list_bucket",
			"GetObject" if version => "get_version",
			"GetObject" => "get_object",
			"HeadObject" if version => "get_version",
			"HeadObject" => "head_object",
			"PutObject" => "put_object",
			"DeleteObject" if version => "delete_version",
			"DeleteObject" => "delete_object",
			"DeleteObjects" => return Ok(()), // Per-item permissions are checked by the handler before any mutation.
			"CopyObject" => "copy_object",
			"CreateMultipartUpload" | "UploadPart" | "UploadPartCopy" | "CompleteMultipartUpload" | "AbortMultipartUpload" => "multipart_write",
			"ListParts" | "ListMultipartUploads" => "list_multipart",
			"ListObjectVersions" | "GetBucketVersioning" => "list_versions",
			_ if name.starts_with("PutBucket") || name.contains("Retention") || name.contains("LegalHold") => {
				return Err(s3s::s3_error!(AccessDenied));
			}
			_ => return Err(s3s::s3_error!(NotImplemented)),
		};
		let bucket = bucket(
			&self.0.pools.foreground,
			context.s3_path().get_bucket_name().ok_or_else(|| s3s::s3_error!(AccessDenied))?,
		)
		.await?;
		let (material, _) =
			crate::management::keys::authorize_identity_with_pool(&self.0.management, &self.0.pools.foreground, &credentials.access_key, bucket, operation)
				.await
				.map_err(error)?;
		context.extensions_mut().insert(crate::objects::client_auth::Authorization {
			material,
			checks: vec![crate::objects::client_auth::Permission {
				bucket,
				operation: operation.to_owned(),
			}],
		});
		context.extensions_mut().insert(bucket);
		Ok(())
	}
}

#[async_trait::async_trait]
impl S3Auth for Auth {
	async fn get_secret_key(&self, access: &str) -> S3Result<SecretKey> {
		if !self.0.management.recovery.permits_s3() {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		let mut connection = self.0.pools.foreground.get().await.map_err(|_| s3s::s3_error!(ServiceUnavailable))?;
		let tx = connection.transaction().await.map_err(|_| s3s::s3_error!(ServiceUnavailable))?;
		let guard = &self.0.management.recovery;
		let row = tx.query_one("SELECT EXISTS(SELECT 1 FROM runtime_state WHERE installation_id=$2 AND site_id=$3 AND epoch=$4 AND NOT recovery_required AND writer_ready),(SELECT k.id FROM key_material k JOIN client_key_binding b ON b.key_material_id=k.id JOIN s3_principal p ON p.id=b.principal_id CROSS JOIN auth_settings a WHERE k.access_key_id=$1 AND NOT k.deleted AND b.enabled AND p.state='active' AND NOT p.deleted AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at>clock_timestamp()) AND (a.client_auth_mode='both' OR a.client_auth_mode='own_only' AND k.kind='own' OR a.client_auth_mode='provider_only' AND k.kind='provider') FOR SHARE OF k)", &[&access,&guard.installation,&guard.site,&guard.epoch]).await.map_err(|_| s3s::s3_error!(ServiceUnavailable))?;
		guard.observe(row.get(0)).map_err(|_| s3s::s3_error!(ServiceUnavailable))?;
		let material = row.get::<_, Option<uuid::Uuid>>(1).ok_or_else(|| s3s::s3_error!(InvalidAccessKeyId))?;
		let value = crate::management::keys::reveal(&self.0.management, &tx, "keys", material)
			.await
			.map_err(|_| s3s::s3_error!(ServiceUnavailable))?;
		let secret = secrecy::SecretString::from(value["secretAccessKey"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?);
		Ok(SecretKey::from(secret.expose_secret().to_owned()))
	}
}
