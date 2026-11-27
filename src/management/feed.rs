mod journal;
mod stream;

pub(super) use stream::subscribe;

use super::{ApiError, Management, Result, auth::Session, cursor, pages};
use crate::{
	runtime::config::{ManagementEvents, ValidatedConfig},
	state::database::Pool,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
	collections::HashMap,
	sync::{Arc, Mutex},
	time::Duration,
};
use tokio::sync::{Notify, Semaphore, watch};
use tokio_postgres::GenericClient;
use uuid::Uuid;

const PURPOSE: &str = "events";
const FRAME_BYTES: u32 = 2048;

pub(crate) struct Feed {
	pool: Pool,
	options: ManagementEvents,
	pub(crate) dirty: Arc<Notify>,
	pub(crate) published: Arc<Notify>,
	draining: watch::Sender<bool>,
	connections: Arc<Semaphore>,
	memory: Arc<Semaphore>,
	sessions: Mutex<HashMap<Vec<u8>, usize>>,
}
impl Feed {
	pub fn new(config: &ValidatedConfig) -> Result<Self> {
		let options = config.config.management.events.clone();
		Ok(Self {
			pool: crate::state::database::pool(&config.config.database, config.postgres_dsn.as_ref().ok_or(ApiError::unavailable())?, 2)?,
			connections: Arc::new(Semaphore::new(options.max_connections)),
			memory: Arc::new(Semaphore::new(options.memory_bytes as usize)),
			options,
			dirty: Arc::new(Notify::new()),
			published: Arc::new(Notify::new()),
			draining: watch::channel(false).0,
			sessions: Mutex::new(HashMap::new()),
		})
	}
	pub fn drain(&self) {
		self.draining.send_replace(true);
	}
}

pub async fn run(state: Arc<Management>, mut stop: watch::Receiver<bool>) {
	let delay = Duration::from_millis(state.feed.options.coalesce_ms);
	let idle = Duration::from_secs(2).max(delay);
	loop {
		if *stop.borrow() {
			break;
		}
		tokio::select! {
			_ = stop.changed() => break,
			result = journal::publish(&state) => match result {
				Ok(true) => state.feed.published.notify_waiters(),
				Ok(false) => {},
				Err(_) => eprintln!("management_feed_publish_pending"),
			},
		}
		tokio::select! {
			_ = stop.changed() => break,
			_ = state.feed.dirty.notified() => {
				tokio::select! {_ = stop.changed() => break,_ = tokio::time::sleep(delay) => {}}
			},
			_ = tokio::time::sleep(idle) => {},
		}
	}
	state.feed.drain();
}

#[derive(Serialize, Deserialize)]
struct Position {
	scope: cursor::Scope,
	epoch: Uuid,
	sequence: i64,
	issued_at: i64,
}
struct Boundary {
	epoch: Uuid,
	floor: i64,
	head: i64,
	now: i64,
	ready: bool,
}
impl Boundary {
	async fn read<C: GenericClient + Sync>(client: &C) -> Result<Self> {
		let row = client
			.query_one(
				"SELECT f.epoch,f.floor,f.head,floor(extract(epoch FROM statement_timestamp()))::bigint,
			        f.projection=p.active_generation AND f.projection=current_setting('hydra.projection_generation')::bigint
			         AND f.recovery_epoch=r.epoch AND f.recovery_declared_at=r.declared_at
			   FROM hydra.ui_feed_state f CROSS JOIN hydra.projection_state p CROSS JOIN hydra.database_recovery r",
				&[],
			)
			.await?;
		Ok(Self {
			epoch: row.get(0),
			floor: row.get(1),
			head: row.get(2),
			now: row.get(3),
			ready: row.get(4),
		})
	}
	fn position(&self, scope: cursor::Scope, sequence: i64) -> Position {
		Position {
			scope,
			epoch: self.epoch,
			sequence,
			issued_at: self.now,
		}
	}
	fn token(&self, state: &Management, scope: &cursor::Scope, sequence: i64) -> Result<String> {
		cursor::seal(state, PURPOSE, &self.position(scope.clone(), sequence))
	}
}

pub(super) async fn snapshot<C: GenericClient + Sync>(client: &C, state: &Management, session: &Session, query: Option<&str>) -> Result<Value> {
	if query.is_some_and(|q| url::form_urlencoded::parse(q.as_bytes()).any(|(name, _)| name != "pageSize")) {
		return Err(ApiError::invalid());
	}
	let query = pages::Query::parse(query)?;
	let boundary = Boundary::read(client).await?;
	if !boundary.ready {
		return Err(ApiError::new(503, "FeedEpochUpdating").retry_after(2));
	}
	let scope = cursor::scope(client, state, session).await?;
	let status = super::status::status(client, state).await?;
	let settings = super::resources::settings(client).await?;
	let mut revisions = vec![
		json!({"collection":"status","revision":status["revision"]}),
		json!({"collection":"settings","revision":settings["revision"]}),
	];
	let mut result = json!({
		"generatedAt":status["observedAt"],
		"eventCursor":boundary.token(state,&scope,boundary.head)?,
		"status": status,
		"settings": settings
	});
	for collection in ["buckets", "sites", "sources", "operations", "capabilities"] {
		let page = pages::list(client, state, &scope, session.full, collection, &query).await?;
		revisions.push(json!({"collection":collection,"revision":page["collectionRevision"]}));
		result[collection] = page;
	}
	result["resourceRevisions"] = json!(revisions);
	Ok(result)
}

fn private(resource: &str) -> bool {
	matches!(resource, "principal" | "key" | "credential" | "user" | "audit")
}
