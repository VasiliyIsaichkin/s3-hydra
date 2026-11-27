mod budget;
mod capabilities;
pub mod checksum;
pub(crate) mod checksum_native;
pub(crate) mod client_auth;
mod conditions;
pub mod copy;
pub mod delete;
mod delete_confirmation;
mod delete_fanout;
mod delete_protection;
#[doc(hidden)]
pub mod delete_state;
pub(crate) mod fanout;
pub(crate) mod fanout_stream;
mod finalization;
pub(crate) mod foreground_pressure;
pub mod get;
mod integrity;
pub mod inventory;
mod inventory_history;
mod inventory_history_apply;
mod inventory_merge;
pub mod model;
pub(crate) mod multipart;
pub(crate) mod native_failure;
mod null_delete;
pub mod observation;
pub mod put;
mod read_admission;
mod read_resume;
pub mod registry;
pub mod repair;
mod repair_payload;
mod repair_permissions;
mod repair_retry;
mod repair_state;
pub mod resolver;
mod selection;
pub(crate) mod settlement;
pub(crate) mod staging;
mod staging_reaper;
pub mod state;
mod version_delete;
pub mod version_mode;
mod version_targets;
pub mod versions;

use crate::{management::Management, runtime::config::Config, state::database::Pools};
use std::sync::Arc;

pub struct ObjectService {
	pub(crate) budget: Arc<budget::Budget>,
	pub management: Arc<Management>,
	pub pools: Pools,
	pub site: uuid::Uuid,
	pub instance: uuid::Uuid,
	pub memory: Arc<tokio::sync::Semaphore>,
	pub requests: Arc<tokio::sync::Semaphore>,
	pub(crate) foreground_requests: Arc<tokio::sync::Semaphore>,
	pub(crate) request_limit: usize,
	pub(crate) read_waiters: Option<Arc<tokio::sync::Semaphore>>,
	pub small_threshold: usize,
	pub memory_bytes: usize,
	pub chunk_bytes: usize,
	pub queue_chunks: usize,
	pub frontend: crate::runtime::config::Frontend,
	pub registry: Arc<registry::Registry>,
	pub repair_concurrency: usize,
	pub observation: crate::runtime::config::Observation,
	pub(crate) connection_limits: crate::runtime::config::Connections,
	pub(crate) shutdown_grace: std::time::Duration,
	pub(crate) connections: Arc<tokio::sync::Semaphore>,
	background_memory: Arc<tokio::sync::Semaphore>,
	background_requests: Arc<tokio::sync::Semaphore>,
	background_bytes: usize,
	native_tasks: Arc<tokio::sync::Mutex<tokio::task::JoinSet<()>>>,
}
impl ObjectService {
	pub fn new(management: Arc<Management>, pools: Pools, config: &Config) -> Arc<Self> {
		let total = config.limits.body_memory_bytes as usize;
		let background = total / 4;
		let foreground_memory = Arc::new(tokio::sync::Semaphore::new(total - background));
		let background_memory = Arc::new(tokio::sync::Semaphore::new(background));
		let requests = Arc::new(tokio::sync::Semaphore::new(config.limits.max_client_requests));
		let budget = Arc::new(budget::Budget::new(foreground_memory.clone(), background_memory.clone(), total));
		budget.configure_foreground(config.limits.max_client_requests);
		Arc::new(Self {
			connection_limits: config.connections.clone(),
			shutdown_grace: config.shutdown.grace_period,
			connections: Arc::new(tokio::sync::Semaphore::new(config.connections.max_connections)),
			budget,
			management,
			pools,
			site: config.site_id,
			instance: config.instance_id,
			memory: foreground_memory,
			requests: requests.clone(),
			foreground_requests: requests,
			request_limit: config.limits.max_client_requests,
			read_waiters: Some(Arc::new(tokio::sync::Semaphore::new(config.limits.max_client_requests * 2))),
			small_threshold: config.limits.small_object_threshold_bytes as usize,
			memory_bytes: total - background,
			chunk_bytes: config.limits.chunk_bytes as usize,
			queue_chunks: config.limits.source_queue_chunks as usize,
			frontend: config.frontend.clone(),
			registry: Arc::new(registry::Registry::default()),
			repair_concurrency: config.limits.repair_concurrency,
			observation: config.observation.clone(),
			background_memory,
			background_requests: Arc::new(tokio::sync::Semaphore::new(config.limits.repair_concurrency * 2)),
			background_bytes: background,
			native_tasks: Arc::new(tokio::sync::Mutex::new(tokio::task::JoinSet::new())),
		})
	}
	pub fn background(&self) -> Arc<Self> {
		let mut pools = self.pools.clone();
		pools.foreground = pools.background.clone();
		Arc::new(Self {
			connection_limits: self.connection_limits.clone(),
			shutdown_grace: self.shutdown_grace,
			connections: self.connections.clone(),
			budget: self.budget.clone(),
			management: self.management.clone(),
			pools,
			site: self.site,
			instance: self.instance,
			memory: self.background_memory.clone(),
			requests: self.background_requests.clone(),
			foreground_requests: self.foreground_requests.clone(),
			request_limit: self.request_limit,
			read_waiters: None,
			small_threshold: self.small_threshold,
			memory_bytes: self.background_bytes,
			chunk_bytes: self.chunk_bytes,
			queue_chunks: self.queue_chunks,
			frontend: self.frontend.clone(),
			registry: self.registry.clone(),
			repair_concurrency: self.repair_concurrency,
			observation: self.observation.clone(),
			background_memory: self.background_memory.clone(),
			background_requests: self.background_requests.clone(),
			background_bytes: self.background_bytes,
			native_tasks: self.native_tasks.clone(),
		})
	}
	pub async fn spawn_native(&self, task: impl std::future::Future<Output = ()> + Send + 'static) {
		let mut tasks = self.native_tasks.lock().await;
		while tasks.try_join_next().is_some() {}
		tasks.spawn(task);
	}
	pub fn queued_requests(&self) -> usize {
		self.read_waiters
			.as_ref()
			.map_or(0, |waiters| self.request_limit * 2 - waiters.available_permits())
	}
	pub async fn finish_native(&self, deadline: tokio::time::Instant) -> bool {
		let mut tasks = std::mem::take(&mut *self.native_tasks.lock().await);
		if tokio::time::timeout_at(deadline, async { while tasks.join_next().await.is_some() {} })
			.await
			.is_err()
		{
			tasks.abort_all();
			while tasks.join_next().await.is_some() {}
			return false;
		}
		true
	}
}
