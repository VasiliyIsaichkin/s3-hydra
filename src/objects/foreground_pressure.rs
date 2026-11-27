//! Site-wide hints protect the shared PG. No client request performs SQL here.
use super::{ObjectService, model::unavailable};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Notify, watch};

pub async fn publish(service: Arc<ObjectService>, mut stopping: watch::Receiver<bool>) {
	let mut last = tokio::time::Instant::now() - Duration::from_secs(1);
	loop {
		tokio::select! {_=stopping.changed()=>break,_=service.budget.pressure_wake.notified()=>{},_=tokio::time::sleep(Duration::from_secs(1))=>{}}
		if !service.budget.local_busy(service.request_limit) {
			continue;
		}
		let due = last + Duration::from_secs(1);
		tokio::select! {_=stopping.changed()=>break,_=tokio::time::sleep_until(due)=>{}}
		if !service.budget.local_busy(service.request_limit) {
			continue;
		}
		last = tokio::time::Instant::now();
		service.budget.remote_pressure(Duration::from_secs(2));
		let result = tokio::select! {_=stopping.changed()=>break,result=store(&service)=>result};
		if result.is_err() {
			eprintln!("foreground_pressure_publication_pending");
		}
	}
}
async fn store(service: &ObjectService) -> s3s::S3Result<()> {
	service.pools.background.get().await.map_err(unavailable)?.execute("INSERT INTO site_foreground_pressure(site_id,instance_id,until_at) VALUES($1,$2,clock_timestamp()+interval '2 seconds') ON CONFLICT(site_id,instance_id) DO UPDATE SET until_at=EXCLUDED.until_at",&[&service.site,&service.instance]).await.map_err(unavailable)?;
	Ok(())
}
pub async fn observe(service: Arc<ObjectService>, wake: Arc<Notify>, mut stopping: watch::Receiver<bool>) {
	loop {
		let result = tokio::select! {_=stopping.changed()=>break,result=refresh(&service)=>result};
		if result.is_err() {
			eprintln!("foreground_pressure_refresh_pending");
		}
		tokio::select! {_=stopping.changed()=>break,_=wake.notified()=>{},_=tokio::time::sleep(Duration::from_secs(30))=>{}}
	}
}
async fn refresh(service: &ObjectService) -> s3s::S3Result<()> {
	let seconds: Option<f64> = service
		.pools
		.background
		.get()
		.await
		.map_err(unavailable)?
		.query_one(
			"SELECT extract(epoch FROM max(until_at)-clock_timestamp())::double precision FROM site_foreground_pressure WHERE site_id=$1 AND until_at>clock_timestamp()",
			&[&service.site],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	if let Some(seconds) = seconds.filter(|s| s.is_finite() && *s > 0.0) {
		service.budget.remote_pressure(Duration::from_secs_f64(seconds.min(5.0)));
	}
	Ok(())
}
