use std::sync::Arc;
use tokio::sync::Semaphore;

pub(crate) async fn yield_to_foreground(service: &crate::objects::ObjectService) {
	if service.foreground_requests.available_permits() <= service.request_limit / 2 || service.budget.foreground_busy(service.request_limit) {
		let _waiting = service.budget.observer_wait();
		wait(&service.foreground_requests, service.request_limit, Some(&service.budget)).await;
	}
}

pub(super) async fn wait(active: &Arc<Semaphore>, limit: usize, budget: Option<&crate::objects::budget::Budget>) {
	while active.available_permits() <= limit / 2 || budget.is_some_and(|b| b.foreground_busy(limit)) {
		tokio::time::sleep(std::time::Duration::from_millis(25)).await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use futures_util::poll;

	#[tokio::test]
	async fn observer_yields_under_foreground_pressure_and_resumes_without_borrowing_slots() {
		let active = Arc::new(Semaphore::new(4));
		let held = active.clone().acquire_many_owned(2).await.unwrap();
		let mut waiting = Box::pin(wait(&active, 4, None));
		assert!(
			poll!(&mut waiting).is_pending(),
			"optional observation must yield at half the foreground request budget"
		);
		assert_eq!(active.available_permits(), 2, "waiting observer cannot reserve foreground slots");
		drop(waiting);
		assert_eq!(active.available_permits(), 2, "cancellation leaves admission unchanged");
		drop(held);
		tokio::time::timeout(std::time::Duration::from_millis(200), wait(&active, 4, None))
			.await
			.unwrap();
		assert_eq!(active.available_permits(), 4);
	}
	#[tokio::test]
	async fn observer_yields_before_foreground_has_acquired_pg_or_body_slots() {
		let active = Arc::new(Semaphore::new(4));
		let budget = Arc::new(crate::objects::budget::Budget::new(
			Arc::new(Semaphore::new(48)),
			Arc::new(Semaphore::new(16)),
			64,
		));
		let requests = (budget.foreground(), budget.foreground());
		let mut waiting = Box::pin(wait(&active, 4, Some(&budget)));
		assert!(
			poll!(&mut waiting).is_pending(),
			"admitted HTTP requests waiting for auth/PG still take priority over optional scans"
		);
		assert_eq!(active.available_permits(), 4);
		assert_eq!(budget.observe(), 0);
		drop(requests);
		tokio::time::timeout(std::time::Duration::from_millis(200), waiting).await.unwrap();
		assert!(!budget.foreground_busy(4));
	}
	#[tokio::test]
	async fn peer_foreground_pressure_defers_idle_observer_but_expires_after_crash() {
		let active = Arc::new(Semaphore::new(4));
		let budget = Arc::new(crate::objects::budget::Budget::new(
			Arc::new(Semaphore::new(48)),
			Arc::new(Semaphore::new(16)),
			64,
		));
		budget.remote_pressure(std::time::Duration::from_millis(150));
		let mut waiting = Box::pin(wait(&active, 4, Some(&budget)));
		assert!(
			poll!(&mut waiting).is_pending(),
			"shared PG pressure must protect a busy peer even if this process has no HTTP requests"
		);
		assert_eq!(budget.observe(), 0);
		tokio::time::timeout(std::time::Duration::from_millis(500), waiting).await.unwrap();
		assert!(!budget.foreground_busy(4), "crashed peer cannot pause observation forever");
	}
}
