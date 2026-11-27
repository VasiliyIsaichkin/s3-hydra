use s3s::{S3Result, s3_error};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) async fn acquire(active: &Arc<Semaphore>, waiters: Option<&Arc<Semaphore>>) -> S3Result<OwnedSemaphorePermit> {
	if let Ok(permit) = active.clone().try_acquire_owned() {
		return Ok(permit);
	}
	// Waiters hold metadata only, never body credits or a PostgreSQL connection.
	let _waiting = waiters
		.ok_or_else(|| s3_error!(SlowDown))?
		.clone()
		.try_acquire_owned()
		.map_err(|_| s3_error!(SlowDown))?;
	tokio::time::timeout(std::time::Duration::from_secs(5), active.clone().acquire_owned())
		.await
		.map_err(|_| s3_error!(SlowDown))?
		.map_err(|_| s3_error!(SlowDown))
}

#[cfg(test)]
mod tests {
	use super::*;
	use futures_util::poll;
	#[tokio::test]
	async fn saturation_waits_bounded_and_releases_queue_on_cancel() {
		let active = Arc::new(Semaphore::new(1));
		let waiters = Arc::new(Semaphore::new(1));
		let held = active.clone().try_acquire_owned().unwrap();
		let mut waiting = Box::pin(acquire(&active, Some(&waiters)));
		assert!(
			poll!(&mut waiting).is_pending(),
			"a temporary full stream budget must apply bounded backpressure"
		);
		assert_eq!(waiters.available_permits(), 0);
		assert!(acquire(&active, Some(&waiters)).await.is_err(), "the metadata queue is bounded too");
		drop(waiting);
		assert_eq!(waiters.available_permits(), 1, "disconnect must release the queued metadata slot");
		let mut waiting = Box::pin(acquire(&active, Some(&waiters)));
		assert!(poll!(&mut waiting).is_pending());
		drop(held);
		let granted = waiting.await.unwrap();
		assert_eq!(active.available_permits(), 0);
		assert_eq!(waiters.available_permits(), 1);
		assert!(acquire(&active, None).await.is_err(), "background reads do not borrow the foreground queue");
		drop(granted);
		assert_eq!(active.available_permits(), 1);
	}

	#[tokio::test]
	async fn timeout_releases_waiter_without_increasing_active_limit() {
		let active = Arc::new(Semaphore::new(1));
		let waiters = Arc::new(Semaphore::new(1));
		let _held = active.clone().try_acquire_owned().unwrap();
		let started = std::time::Instant::now();
		assert!(acquire(&active, Some(&waiters)).await.is_err());
		assert!(started.elapsed() >= std::time::Duration::from_secs(5));
		assert_eq!(waiters.available_permits(), 1);
		assert_eq!(active.available_permits(), 0);
	}
}
