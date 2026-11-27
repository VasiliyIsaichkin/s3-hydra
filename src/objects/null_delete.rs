use super::{ObjectService, model::unavailable, registry::Source, settlement};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	operation::delete_object::DeleteObjectOutput,
	types::{Delete, ObjectIdentifier},
};
use uuid::Uuid;

/// Standard exact-version DeleteObjects form. Never selected by vendor name.
pub(super) async fn publish(service: &ObjectService, source: &Source, attempt: Uuid, token: i64, key: &str) -> s3s::S3Result<DeleteObjectOutput> {
	let result = source
		.native
		.client
		.delete_objects()
		.bucket(&source.native.descriptor.bucket)
		.delete(
			Delete::builder()
				.objects(ObjectIdentifier::builder().key(key).version_id("null").build().map_err(unavailable)?)
				.build()
				.map_err(unavailable)?,
		)
		.send()
		.await;
	let response = match result {
		Ok(r) => r,
		Err(e) => {
			if super::native_failure::definitive(&e, e.code(), e.raw_response().map(|r| r.status().as_u16())) {
				settlement::rejected(service, attempt, token, super::native_failure::safe_code(&e, e.code())).await?;
			}
			return Err(if e.raw_response().is_some_and(|r| r.status().as_u16() == 403) {
				s3s::s3_error!(AccessDenied)
			} else {
				s3s::s3_error!(ServiceUnavailable)
			});
		}
	};
	if let Some(error) = response.errors().first() {
		settlement::rejected(service, attempt, token, super::native_failure::native_code(error.code())).await?;
		return Err(if error.code() == Some("AccessDenied") {
			s3s::s3_error!(AccessDenied)
		} else {
			s3s::s3_error!(ServiceUnavailable)
		});
	}
	let deleted = response
		.deleted()
		.iter()
		.find(|d| d.key() == Some(key) && d.version_id() == Some("null"))
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let point = source
		.native
		.client
		.get_object()
		.bucket(&source.native.descriptor.bucket)
		.key(key)
		.version_id("null")
		.range("bytes=0-0")
		.send()
		.await;
	if !point.is_err_and(|e| matches!(e.code(), Some("NoSuchVersion" | "NoSuchKey")) && e.raw_response().is_some_and(|r| r.status().as_u16() == 404)) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	Ok(DeleteObjectOutput::builder()
		.version_id("null")
		.set_delete_marker(deleted.delete_marker)
		.build())
}
