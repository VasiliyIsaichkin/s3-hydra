//! Explicit recovery only: enumerate OFF sources without accepting or removing unknown data.
use super::{
	ObjectService,
	page::Page,
	state::{self, Job},
	unavailable,
	version_page::VersionPage,
};
use std::sync::Arc;

pub(super) async fn off_page(service: &Arc<ObjectService>, job: &Job) -> s3s::S3Result<()> {
	let source = service.registry.inventory_source(service, job.bucket, job.source).await?;
	if source.config != job.config || source.credential != job.credential {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let mode = state::mode(service, job).await?;
	state::rate(service, job, false).await?;
	let (more, cursor, version_cursor, keys) = if mode == crate::objects::version_mode::Mode::Never {
		let list = source
			.native
			.client
			.list_objects_v2()
			.bucket(&source.native.descriptor.bucket)
			.max_keys(service.observation.page_size as i32)
			.set_continuation_token(job.cursor.clone())
			.send()
			.await
			.map_err(unavailable)?;
		let page = Page::new(list.contents(), job.key.as_deref(), service.observation.page_size)?;
		(
			list.is_truncated() == Some(true),
			list.next_continuation_token().map(str::to_owned),
			None,
			page.keys,
		)
	} else {
		let list = source
			.native
			.client
			.list_object_versions()
			.bucket(&source.native.descriptor.bucket)
			.max_keys(service.observation.page_size as i32)
			.set_key_marker(job.cursor.clone())
			.set_version_id_marker(job.version_cursor.clone())
			.send()
			.await
			.map_err(unavailable)?;
		let page = VersionPage::new(&list, job.key.as_deref(), service.observation.page_size)?;
		(
			list.is_truncated() == Some(true),
			list.next_key_marker().map(str::to_owned),
			list.next_version_id_marker().map(str::to_owned),
			page.keys,
		)
	};
	let last = keys.last().cloned().or_else(|| job.key.clone());
	if more && (cursor.is_none() || cursor == job.cursor && version_cursor == job.version_cursor || last < job.key) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	state::guard(&tx, service, job).await?;
	// No observed_object writes: OFF's unknown native keys remain outside the catalogue.
	tx.execute("UPDATE observation_checkpoint SET cursor=$4,version_cursor=$5,key_cursor=$6,stage=$7,pages=pages+1,objects_listed=objects_listed+$8,lease_owner=NULL,lease_until=NULL WHERE source_id=$1 AND lease_owner=$2 AND lease_token=$3", &[&job.source,&service.instance,&job.token,&if more {cursor} else {None},&if more {version_cursor} else {None},&if more {last} else {None},&if more {"current"} else {"authority"},&(keys.len() as i64)]).await.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}
