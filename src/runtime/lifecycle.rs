use std::sync::{
	Arc, Mutex,
	atomic::{AtomicU8, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::time::Instant;

/// Local admission only. It never revokes an already dispatched S3 operation.
pub struct Lifecycle {
	phase: AtomicU8,
	active: AtomicUsize,
	deadline: Mutex<Option<Instant>>,
}
impl Lifecycle {
	pub fn ready() -> Arc<Self> {
		Arc::new(Self {
			phase: AtomicU8::new(1),
			active: AtomicUsize::new(0),
			deadline: Mutex::new(None),
		})
	}
	pub fn starting(&self) {
		let _ = self.phase.compare_exchange(1, 0, Ordering::SeqCst, Ordering::SeqCst);
	}
	pub fn start(&self) {
		let _ = self.phase.compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst);
	}
	pub fn is_serving(&self) -> bool {
		self.phase.load(Ordering::SeqCst) == 1
	}
	pub fn phase(&self) -> &'static str {
		match self.phase.load(Ordering::SeqCst) {
			0 => "starting",
			1 => "serving",
			2 => "draining",
			_ => "stopped",
		}
	}
	pub fn active(&self) -> usize {
		self.active.load(Ordering::SeqCst)
	}
	pub fn admit(self: &Arc<Self>) -> Option<Admission> {
		if !self.is_serving() {
			return None;
		}
		self.active.fetch_add(1, Ordering::SeqCst);
		let guard = Admission(self.clone());
		self.is_serving().then_some(guard)
	}
	pub fn begin_drain(&self, grace: Duration) -> Instant {
		let mut deadline = self.deadline.lock().expect("lifecycle deadline mutex");
		let value = *deadline.get_or_insert_with(|| Instant::now() + grace);
		self.phase.store(2, Ordering::SeqCst);
		value
	}
	pub fn stop(&self) {
		self.phase.store(3, Ordering::SeqCst);
	}
}
pub struct Admission(Arc<Lifecycle>);
impl Drop for Admission {
	fn drop(&mut self) {
		self.0.active.fetch_sub(1, Ordering::SeqCst);
	}
}

#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DrainOutcome {
	Drained,
	DeadlineReached,
}
