use super::{
	ObjectService,
	page::Page,
	state::{self, Job},
	unavailable,
};
use std::sync::Arc;

pub(super) async fn page(service: &Arc<ObjectService>, job: &Job) -> s3s::S3Result<()> {
	if !job.observe {
		if job.recovery_walk && job.stage == "current" {
			return super::native_walk::off_page(service, job).await;
		}
		return super::authority::page(service, job).await;
	}
	if job.stage == "gaps" {
		return super::gaps::pending(service, job).await;
	}
	if matches!(job.stage.as_str(), "confirm" | "versions_confirm" | "retry") {
		return super::apply::pending(service, job).await;
	}
	if job.stage == "versions_audit" {
		return super::versions::audit(service, job).await;
	}
	let source = service.registry.inventory_source(service, job.bucket, job.source).await?;
	if source.config != job.config || source.credential != job.credential {
		return Err(s3s::s3_error!(OperationAborted));
	}
	if state::mode(service, job).await? != crate::objects::version_mode::Mode::Never {
		return super::versions::page(service, job, &source).await;
	}
	state::rate(service, job, false).await?;
	let listing = source
		.native
		.client
		.list_objects_v2()
		.bucket(&source.native.descriptor.bucket)
		.max_keys(service.observation.page_size as i32)
		.set_continuation_token(job.cursor.clone())
		.send()
		.await
		.map_err(unavailable)?;
	let more = listing.is_truncated() == Some(true);
	let cursor = listing.next_continuation_token().map(str::to_owned);
	if more && (cursor.is_none() || cursor == job.cursor) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let page = Page::new(listing.contents(), job.key.as_deref(), service.observation.page_size)?;
	let previous = page.keys.last().cloned().or_else(|| job.key.clone());
	if more && previous <= job.key {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	super::priority::yield_to_foreground(service).await;
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	page.remember(&tx, job.source, job.epoch, job.scan, job.observe && !job.baseline).await?;
	if job.observe && !job.baseline {
		let snapshot = super::gaps::Snapshot {
			scan: job.scan,
			epoch: job.epoch,
			page,
			cursor,
			more,
			after: job.key.clone(),
			end: if more { previous } else { None },
		};
		tx.execute("UPDATE observation_checkpoint SET stage='gaps',baseline=jsonb_set(baseline,'{pendingPage}',$4),lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token,&serde_json::to_value(snapshot).map_err(unavailable)?]).await.map_err(unavailable)?;
		return crate::state::commit(tx).await.map_err(unavailable);
	}
	if more {
		tx.execute("UPDATE observation_checkpoint SET cursor=$4,key_cursor=$5,pages=pages+1,objects_listed=objects_listed+$6,lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3",&[&job.source,&service.instance,&job.token,&cursor,&previous,&(page.keys.len() as i64)]).await.map_err(unavailable)?;
	} else {
		tx.execute(
			"UPDATE observation_checkpoint SET pages=pages+1,objects_listed=objects_listed+$2 WHERE source_id=$1",
			&[&job.source, &(page.keys.len() as i64)],
		)
		.await
		.map_err(unavailable)?;
		super::apply::finish(&tx, service, job).await?;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}
