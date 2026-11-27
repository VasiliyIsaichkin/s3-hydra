//! Scheduled, bounded external observation. Never called from the foreground read path.
mod apply;
pub(super) mod authority;
mod authority_retry;
mod gaps;
pub(super) mod initial;
mod native_walk;
pub(crate) mod page;
pub(crate) mod priority;
mod scan;
mod state;
pub(crate) mod version_page;
mod versions;

use super::{ObjectService, model::unavailable};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Notify, watch};

pub async fn serve(service: Arc<ObjectService>, wake: Arc<Notify>, mut shutdown: watch::Receiver<bool>) {
	loop {
		if *shutdown.borrow() {
			break;
		}
		let result = tokio::select! { _=shutdown.changed()=>break, result=pending(&service)=>result };
		match result {
			Ok(true) => continue,
			Err(_) => eprintln!("observation_pending"),
			Ok(false) => {}
		}
		let delay = state::delay(&service).await.unwrap_or(service.observation.queue_poll_interval);
		tokio::select! { _=shutdown.changed()=>break, _=wake.notified()=>{}, _=tokio::time::sleep(delay)=>{} }
	}
}

pub async fn pending(service: &Arc<ObjectService>) -> s3s::S3Result<bool> {
	pending_binding(service, None).await
}

pub(crate) async fn pending_binding(service: &Arc<ObjectService>, binding: Option<uuid::Uuid>) -> s3s::S3Result<bool> {
	if !service.management.recovery.permits_native_background() {
		return Ok(false);
	}
	let Some(_admission) = service.management.lifecycle.admit() else {
		return Ok(false);
	};
	let Some(job) = state::claim(service, binding).await? else {
		return Ok(false);
	};
	let renewal = service.clone();
	let source = job.source;
	let token = job.token;
	let pulse = tokio::spawn(async move {
		loop {
			tokio::time::sleep(Duration::from_secs(20)).await;
			let Ok(db) = renewal.pools.background.get().await else {
				break;
			};
			if !matches!(db.execute("UPDATE observation_checkpoint SET lease_until=clock_timestamp()+interval '60 seconds' WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3 AND lease_until>clock_timestamp()",&[&source,&renewal.instance,&token]).await,Ok(1)) {break;}
		}
	});
	struct Pulse(tokio::task::JoinHandle<()>);
	impl Drop for Pulse {
		fn drop(&mut self) {
			self.0.abort();
		}
	}
	let _pulse = Pulse(pulse);
	priority::yield_to_foreground(service).await;
	let result = scan::page(service, &job).await;
	if result.is_err() {
		service.pools.background.get().await.map_err(unavailable)?.execute("UPDATE observation_checkpoint SET phase='failed',last_error='ObservationPageUnavailable',lease_owner=NULL,lease_until=NULL,next_run_at=clock_timestamp()+interval '30 seconds' WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token]).await.map_err(unavailable)?;
	}
	println!(
		"{}",
		serde_json::json!({"event":"observation_page_finished","sourceId":job.source,"scanId":job.scan,"leaseToken":job.token,"result":if result.is_ok(){"committed"}else{"not_committed"}})
	);
	result.map(|()| true)
}
