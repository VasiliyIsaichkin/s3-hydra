use super::{ObjectService, model::unavailable};
use crate::state::capabilities::{BucketGuard, Requirement};
use uuid::Uuid;

pub async fn history_for_write(service: &ObjectService, bucket: Uuid) -> s3s::S3Result<super::version_mode::Mode> {
	let mode = super::version_mode::resolve(service, bucket).await?;
	if mode != super::version_mode::Mode::Never {
		require(service, bucket, "history", "Versioning", "functional_positive_negative").await?;
	}
	Ok(mode)
}

pub async fn require(service: &ObjectService, bucket: Uuid, feature: &str, operation: &str, evidence: &str) -> s3s::S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let guard = BucketGuard::lock(&mut db, bucket).await.map_err(unavailable)?;
	guard
		.require(&Requirement {
			feature,
			operation,
			evidence: &[evidence.to_owned()],
			event_id: Uuid::new_v4(),
		})
		.await
		.map_err(|_| {
			if feature == "basic" {
				s3s::s3_error!(ServiceUnavailable)
			} else {
				s3s::s3_error!(NotImplemented)
			}
		})?;
	guard.commit().await.map_err(unavailable)
}
