//! Per-source feedback. Healthy dispatch never consults PG; recovery starts are
//! globally paced in local PG. No request is retried or body buffered here.
pub(super) mod http;
mod pending;
mod policy;
mod store;

use std::{
	collections::HashMap,
	sync::{
		Arc, Mutex,
		atomic::{AtomicUsize, Ordering},
	},
	time::{Duration, Instant},
};
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
#[error("source_backpressure_before_dispatch")]
pub(crate) struct BeforeDispatch;

pub(crate) fn before_dispatch(error: &(dyn std::error::Error + 'static)) -> bool {
	caused_by::<BeforeDispatch>(error)
}

pub(super) fn caused_by<T: std::error::Error + 'static>(error: &(dyn std::error::Error + 'static)) -> bool {
	let mut next = Some(error);
	for _ in 0..32 {
		let Some(error) = next else {
			break;
		};
		if error.downcast_ref::<T>().is_some() {
			return true;
		}
		// std::io::Error::source skips the boxed custom error itself. Inspect
		// get_ref first so our local marker survives SDK/hyper IO wrapping.
		next = error
			.downcast_ref::<std::io::Error>()
			.and_then(|e| e.get_ref())
			.map(|e| e as &(dyn std::error::Error + 'static))
			.or_else(|| error.source());
	}
	false
}

#[derive(Clone)]
pub(super) struct Snapshot {
	pub epoch: i64,
	pub strikes: i32,
	pub parallel: usize,
	pub retry_at: Instant,
	pub next_at: Instant,
}
impl Snapshot {
	fn read(row: &tokio_postgres::Row, offset: usize) -> Self {
		let now = Instant::now();
		Self {
			epoch: row.get(offset),
			strikes: row.get(offset + 1),
			parallel: row.get::<_, i32>(offset + 2) as usize,
			retry_at: now + Duration::from_millis(row.get::<_, f64>(offset + 3).max(0.0).ceil() as u64),
			next_at: now + Duration::from_millis(row.get::<_, f64>(offset + 4).max(0.0).ceil() as u64),
		}
	}
}

pub struct Hub {
	pool: crate::state::database::Pool,
	maximum: usize,
	gates: Mutex<HashMap<Uuid, Arc<Gate>>>,
}
pub(crate) struct Gate {
	pool: crate::state::database::Pool,
	source: Uuid,
	projection: i64,
	config: i64,
	credential: i64,
	maximum: usize,
	active: AtomicUsize,
	state: Mutex<Option<Snapshot>>,
	pending: pending::Pending,
}
#[derive(Clone)]
struct Feedback {
	id: Uuid,
	status: u16,
	hint: i64,
	jitter: i64,
	code: Option<&'static str>,
}
impl std::fmt::Debug for Gate {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("SourceBackpressure").field("source", &self.source).finish_non_exhaustive()
	}
}
impl Hub {
	/// Reuse the source-selection row: no extra healthy-path PG round trip.
	pub(crate) fn observe(&self, source: Uuid, projection: i64, config: i64, credential: i64, row: &tokio_postgres::Row, offset: usize) {
		if row.get::<_, Option<i64>>(offset).is_none() {
			return;
		}
		if let Some(gate) = self
			.gates
			.lock()
			.expect("backpressure map")
			.get(&source)
			.filter(|g| g.projection == projection && g.config == config && g.credential == credential)
		{
			gate.accept_snapshot(Snapshot::read(row, offset));
		}
	}
	pub fn new(pool: crate::state::database::Pool, maximum: usize) -> Arc<Self> {
		Arc::new(Self {
			pool,
			maximum,
			gates: Mutex::new(HashMap::new()),
		})
	}
	pub(crate) async fn gate(&self, source: Uuid, projection: i64, config: i64, credential: i64) -> super::Result<Arc<Gate>> {
		if let Some(gate) = self
			.gates
			.lock()
			.expect("backpressure map")
			.get(&source)
			.filter(|g| g.projection == projection && g.config == config && g.credential == credential)
			.cloned()
		{
			return Ok(gate);
		}
		let gate = Arc::new(Gate {
			pool: self.pool.clone(),
			source,
			projection,
			config,
			credential,
			maximum: self.maximum,
			active: AtomicUsize::new(0),
			state: Mutex::new(None),
			pending: pending::Pending::default(),
		});
		gate.refresh().await.map_err(|_| super::Error::local("BackpressureStateUnavailable"))?;
		let mut gates = self.gates.lock().expect("backpressure map");
		let found = gates.entry(source).or_insert_with(|| gate.clone());
		if found.projection != projection || found.config != config || found.credential != credential {
			*found = gate.clone();
		}
		Ok(found.clone())
	}
	pub async fn refresh(&self) -> super::Result<()> {
		let gates: Vec<_> = self.gates.lock().expect("backpressure map").values().cloned().collect();
		for gate in gates {
			gate.refresh().await.map_err(|_| super::Error::local("BackpressureStateUnavailable"))?;
		}
		Ok(())
	}
}
impl Gate {
	async fn persist(&self, feedback: Feedback) -> Result<(), ()> {
		self.pending
			.persist(&feedback, || self.failed(feedback.status, feedback.hint, feedback.jitter, feedback.code))
			.await
	}
	async fn request(self: &Arc<Self>, mutation: bool) -> Result<Permit, BeforeDispatch> {
		let deadline = Instant::now() + Duration::from_secs(2);
		loop {
			match self.enter().await {
				Ok(permit) => return Ok(permit),
				Err(_) if mutation && Instant::now() < deadline => {
					let state = self.state.lock().expect("backpressure state").clone();
					if state.is_none_or(|s| Instant::now() < s.retry_at) {
						return Err(BeforeDispatch);
					}
					tokio::time::sleep(Duration::from_millis(25)).await;
				}
				Err(error) => return Err(error),
			}
		}
	}
	async fn enter(self: &Arc<Self>) -> Result<Permit, BeforeDispatch> {
		if self.pending.get().is_some() {
			return Err(BeforeDispatch);
		}
		let snapshot = {
			let mut state = self.state.lock().expect("backpressure state");
			let Some(snapshot) = state.as_mut().filter(|s| s.strikes > 0) else {
				self.active.fetch_add(1, Ordering::Relaxed);
				return Ok(Permit {
					gate: self.clone(),
					epoch: None,
				});
			};
			let now = Instant::now();
			if now < snapshot.retry_at || now < snapshot.next_at {
				return Err(BeforeDispatch);
			}
			if self
				.active
				.try_update(Ordering::AcqRel, Ordering::Relaxed, |n| (n < snapshot.parallel).then_some(n + 1))
				.is_err()
			{
				return Err(BeforeDispatch);
			}
			snapshot.next_at = now + Duration::from_millis(50);
			snapshot.clone()
		};
		let permit = Permit {
			gate: self.clone(),
			epoch: Some(snapshot.epoch),
		};
		if !self.claim(snapshot.epoch).await.map_err(|_| BeforeDispatch)? {
			return Err(BeforeDispatch);
		}
		Ok(permit)
	}
	pub(crate) async fn feedback(&self, epoch: Option<i64>, status: Option<u16>, retry: Option<&str>) {
		self.feedback_event(epoch, status, status, retry, None).await;
	}
	pub(crate) async fn modeled_feedback(&self, epoch: Option<i64>, wire_status: u16, classification: u16, retry: Option<&str>, code: &'static str) {
		self.feedback_event(epoch, Some(wire_status), Some(classification), retry, Some(code)).await;
	}
	async fn feedback_event(&self, epoch: Option<i64>, wire_status: Option<u16>, classification: Option<u16>, retry: Option<&str>, code: Option<&'static str>) {
		if policy::failure(classification) {
			// Apply a local bound before durable feedback. Failure to save never
			// makes this source healthy or authorizes a mutation replay.
			let hint = policy::retry_after(retry, time::OffsetDateTime::now_utc());
			let jitter = (Uuid::new_v4().as_u128() % 251) as i64;
			{
				let mut state = self.state.lock().expect("backpressure state");
				let strikes = state.as_ref().map_or(1, |s| (s.strikes + 1).min(16));
				let wait = hint.max((1000i64 << (strikes - 1).min(5)).min(30000)) + jitter;
				let due = Instant::now() + Duration::from_millis(wait as u64);
				*state = Some(Snapshot {
					epoch: state.as_ref().map_or(0, |s| s.epoch),
					strikes,
					parallel: state.as_ref().map_or(self.maximum, |s| s.parallel).div_ceil(2).max(1),
					retry_at: due,
					next_at: due,
				});
			}
			let feedback = Feedback {
				id: Uuid::new_v4(),
				status: wire_status.unwrap_or(0),
				hint,
				jitter,
				code,
			};
			self.pending.set(feedback.clone());
			if hint == 86_400_000 {
				println!(
					"{}",
					serde_json::json!({"event":"source_retry_after_at_limit","sourceId":self.source,"limitMs":86_400_000})
				);
			}
			if !matches!(tokio::time::timeout(Duration::from_secs(2), self.persist(feedback)).await, Ok(Ok(()))) {
				eprintln!("{}", serde_json::json!({"event":"source_backpressure_feedback_pending","sourceId":self.source}));
			}
		} else if policy::responsive(classification)
			&& let Some(epoch) = epoch
		{
			let _ = tokio::time::timeout(Duration::from_secs(2), self.succeeded(epoch)).await;
		}
	}
}
struct Permit {
	gate: Arc<Gate>,
	epoch: Option<i64>,
}
impl Drop for Permit {
	fn drop(&mut self) {
		self.gate.active.fetch_sub(1, Ordering::AcqRel);
	}
}
