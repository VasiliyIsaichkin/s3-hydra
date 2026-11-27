use std::sync::{
	Arc,
	atomic::{AtomicU64, AtomicUsize, Ordering},
};
use tokio::sync::Semaphore;

pub(crate) struct Budget {
	foreground: Arc<Semaphore>,
	background: Arc<Semaphore>,
	limit: usize,
	high_water: AtomicUsize,
	observer_waiters: AtomicUsize,
	observer_deferred: AtomicUsize,
	foreground_inflight: AtomicUsize,
	pressure_threshold: AtomicUsize,
	site_until: AtomicU64,
	started: std::time::Instant,
	pub pressure_wake: tokio::sync::Notify,
}
impl Budget {
	pub fn new(foreground: Arc<Semaphore>, background: Arc<Semaphore>, limit: usize) -> Self {
		Self {
			foreground,
			background,
			limit,
			high_water: AtomicUsize::new(0),
			observer_waiters: AtomicUsize::new(0),
			observer_deferred: AtomicUsize::new(0),
			foreground_inflight: AtomicUsize::new(0),
			pressure_threshold: AtomicUsize::new(usize::MAX),
			site_until: AtomicU64::new(0),
			started: std::time::Instant::now(),
			pressure_wake: tokio::sync::Notify::new(),
		}
	}
	pub fn observe(&self) -> usize {
		let used = self
			.limit
			.saturating_sub(self.foreground.available_permits() + self.background.available_permits());
		self.high_water.fetch_max(used, Ordering::Relaxed);
		used
	}
	pub fn prometheus(&self) -> String {
		let used = self.observe();
		format!(
			"s3_hydra_body_credit_limit_bytes {}\ns3_hydra_body_credit_in_use_bytes {}\ns3_hydra_body_credit_observed_high_water_bytes {}\ns3_hydra_observer_foreground_waiters {}\ns3_hydra_observer_foreground_deferred_total {}\ns3_hydra_foreground_inflight_requests {}\ns3_hydra_foreground_site_pressure {}\n",
			self.limit,
			used,
			self.high_water.load(Ordering::Relaxed),
			self.observer_waiters.load(Ordering::Relaxed),
			self.observer_deferred.load(Ordering::Relaxed),
			self.foreground_inflight.load(Ordering::Relaxed),
			u8::from(self.site_until.load(Ordering::Relaxed) > self.now_ms())
		)
	}
	pub fn foreground(self: &Arc<Self>) -> Foreground {
		let count = self.foreground_inflight.fetch_add(1, Ordering::Relaxed) + 1;
		if count == self.pressure_threshold.load(Ordering::Relaxed) {
			self.pressure_wake.notify_one();
		}
		Foreground(self.clone())
	}
	pub fn configure_foreground(&self, limit: usize) {
		self.pressure_threshold.store(limit.div_ceil(4), Ordering::Relaxed);
	}
	pub fn local_busy(&self, limit: usize) -> bool {
		self.foreground_inflight.load(Ordering::Relaxed) >= limit.div_ceil(4)
	}
	pub fn foreground_busy(&self, limit: usize) -> bool {
		self.local_busy(limit) || self.site_until.load(Ordering::Relaxed) > self.now_ms()
	}
	fn now_ms(&self) -> u64 {
		self.started.elapsed().as_millis().min(u64::MAX as u128 - 5000) as u64
	}
	pub fn remote_pressure(&self, remaining: std::time::Duration) {
		let deadline = self.now_ms() + remaining.as_millis().min(5000) as u64;
		self.site_until.fetch_max(deadline, Ordering::Relaxed);
	}
	pub(super) fn observer_wait(&self) -> ObserverWait<'_> {
		self.observer_waiters.fetch_add(1, Ordering::Relaxed);
		self.observer_deferred.fetch_add(1, Ordering::Relaxed);
		ObserverWait(self)
	}
}
pub(crate) struct Foreground(Arc<Budget>);
impl Drop for Foreground {
	fn drop(&mut self) {
		self.0.foreground_inflight.fetch_sub(1, Ordering::Relaxed);
	}
}
pub(super) struct ObserverWait<'a>(&'a Budget);
impl Drop for ObserverWait<'_> {
	fn drop(&mut self) {
		self.0.observer_waiters.fetch_sub(1, Ordering::Relaxed);
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	#[test]
	fn counters_include_both_pools_and_survive_release() {
		let front = Arc::new(Semaphore::new(48));
		let back = Arc::new(Semaphore::new(16));
		let budget = Budget::new(front.clone(), back.clone(), 64);
		let a = front.try_acquire_many(8).unwrap();
		let b = back.try_acquire_many(4).unwrap();
		assert_eq!(budget.observe(), 12);
		drop((a, b));
		assert_eq!(budget.observe(), 0);
		assert!(budget.prometheus().contains("observed_high_water_bytes 12"));
		let waiting = budget.observer_wait();
		assert!(budget.prometheus().contains("observer_foreground_waiters 1"));
		drop(waiting);
		assert!(budget.prometheus().contains("observer_foreground_waiters 0"));
		assert!(budget.prometheus().contains("observer_foreground_deferred_total 1"));
	}
}
