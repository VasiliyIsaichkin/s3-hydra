//! Verify only the selected changed key after a copy cannot be opened.
//! No LIST, import, user PUT, or replay of an unknown mutation occurs here.
use super::{ObjectService, get::ReadPlan, model::unavailable};
use s3s::S3Result;
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

pub async fn recheck(service: &Arc<ObjectService>, plan: &ReadPlan, operation: Uuid) -> S3Result<()> {
	if service.management.peer_context.is_none() || plan.version_id.as_deref().is_some_and(|v| v != "null") {
		return Ok(());
	}
	let allowed: bool = service
		.pools
		.background
		.get()
		.await
		.map_err(unavailable)?
		.query_one("SELECT hydra_background_allowed($1)", &[&plan.bucket])
		.await
		.map_err(unavailable)?
		.get(0);
	if !allowed {
		return Ok(());
	}
	for source in service.registry.sources(service, plan.bucket).await? {
		let mapping = service
			.pools
			.background
			.get()
			.await
			.map_err(unavailable)?
			.query_opt(
				"SELECT generation,native_version_id,native_etag FROM replica_state WHERE revision_id=$1 AND source_id=$2",
				&[&plan.revision, &source.id],
			)
			.await
			.map_err(unavailable)?;
		let Some(mapping) = mapping else { continue };
		let version: Option<String> = mapping.get(1);
		let etag: Option<String> = mapping.get(2);
		if version.as_deref().is_some_and(|v| v != "null") {
			continue;
		}
		let head = tokio::time::timeout(
			Duration::from_secs(5),
			source
				.native
				.client
				.head_object()
				.bucket(&source.native.descriptor.bucket)
				.key(&plan.key)
				.set_version_id(version.clone())
				.send(),
		)
		.await;
		let mut recovered = None;
		let state = match head {
			Ok(Ok(head)) => {
				if head.version_id.as_deref().is_some_and(|v| v != "null") {
					continue;
				}
				if head.e_tag == etag && head.content_length == Some(plan.size) {
					continue;
				}
				match super::inventory::read_selected(&source, &plan.key, service, version.as_deref()).await {
					Ok(facts) if facts.0.size == plan.size && facts.0.sha256 == plan.sha => {
						recovered = Some((facts.1, facts.2));
						"verified"
					}
					Ok(_) => "stale",
					Err(_) => continue,
				}
			}
			Ok(Err(e)) if e.raw_response().is_some_and(|r| r.status().as_u16() == 404) => "missing",
			_ => continue,
		};
		let mut db = service.pools.background.get().await.map_err(unavailable)?;
		let tx = db.transaction().await.map_err(unavailable)?;
		let guard=tx.query_opt("SELECT h.head_revision_id FROM object_head h JOIN source_connection s ON s.id=$3 JOIN backend_credential c ON c.profile_id=s.credential_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND h.head_revision_id=$4 AND h.state IN ('live','payload_lost') AND s.config_generation=$5 AND c.generation=$6 AND hydra_background_allowed($1) FOR UPDATE OF h FOR SHARE OF s,c", &[&plan.bucket,&plan.key.as_bytes(),&source.id,&plan.revision,&source.config,&source.credential]).await.map_err(unavailable)?;
		if guard.is_none() {
			return Err(s3s::s3_error!(OperationAborted));
		}
		let updated=tx.execute("UPDATE replica_state SET state=$6,native_etag=COALESCE($7,native_etag),native_version_id=CASE WHEN $6='verified' THEN $8 ELSE native_version_id END,generation=generation+1,last_verified=clock_timestamp() WHERE revision_id=$1 AND source_id=$2 AND generation=$3 AND native_version_id IS NOT DISTINCT FROM $4 AND native_etag IS NOT DISTINCT FROM $5", &[&plan.revision,&source.id,&mapping.get::<_,i64>(0),&version,&etag,&state,&recovered.as_ref().map(|v|v.0.clone()),&recovered.as_ref().and_then(|v|v.1.clone())]).await.map_err(unavailable)?;
		if updated == 1 {
			crate::replication::materialize::availability(&tx, plan.bucket, plan.key.as_bytes())
				.await
				.map_err(unavailable)?;
			crate::replication::capture::replica(&tx, service.management.peer_context.expect("peer checked"), plan.revision, source.id, operation)
				.await
				.map_err(unavailable)?;
		}
		crate::state::commit(tx).await.map_err(unavailable)?;
	}
	Ok(())
}
