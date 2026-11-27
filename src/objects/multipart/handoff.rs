use super::{
	super::{ObjectService, model::unavailable},
	manifest::{self, Manifest, Part},
};
use crate::replication::multipart_owner;
use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream};
use s3s::S3Result;
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

fn anchor(service: Arc<ObjectService>, manifest: Arc<Manifest>, source: super::super::registry::Source, key: String) -> BoxFuture<'static, bool> {
	async move {
		tokio::time::timeout(Duration::from_secs(5), manifest::native_parts(&service, &manifest, &source, &key))
			.await
			.is_ok_and(|r| r.is_ok())
	}
	.boxed()
}

pub async fn pending(service: &Arc<ObjectService>) -> S3Result<()> {
	let Some(context) = service.management.peer_context else { return Ok(()) };
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	if let Some(row) = tx
		.query_opt(
			"SELECT id FROM multipart_handoff WHERE state='draining' AND from_site=$1 ORDER BY updated_at,id LIMIT 1",
			&[&context.site],
		)
		.await
		.map_err(unavailable)?
	{
		multipart_owner::grant(&tx, context, row.get(0)).await.map_err(unavailable)?;
	}
	crate::state::commit(tx).await.map_err(unavailable)?;
	drop(db);
	let Some(_slot) = service.requests.clone().try_acquire_owned().ok() else {
		return Ok(());
	};
	let Some(_credits) = service.memory.clone().try_acquire_many_owned(8 * 1048576).ok() else {
		return Ok(());
	};
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let row=tx.query_opt("WITH candidate AS (SELECT id FROM multipart_handoff WHERE state='granted' AND to_site=$1 AND retry_at<=clock_timestamp() AND (verify_until IS NULL OR verify_until<=clock_timestamp()) ORDER BY retry_at,id FOR UPDATE SKIP LOCKED LIMIT 1) UPDATE multipart_handoff h SET verify_owner=$2,verify_token=verify_token+1,verify_until=clock_timestamp()+interval '15 seconds',retry_at=clock_timestamp()+interval '1 second' FROM candidate c,multipart_upload u WHERE h.id=c.id AND u.logical_upload_id=h.upload_id AND u.owner_site_id=h.from_site AND u.owner_epoch=h.owner_epoch AND u.dispatch_closed RETURNING h.id,h.upload_id,h.verify_token,h.manifest_hash,u.bucket_id,u.key_bytes,u.generation,u.acknowledged_manifest_revision,u.anchor_sources,u.metadata",&[&context.site,&service.instance]).await.map_err(unavailable)?;
	let Some(row) = row else { return Ok(()) };
	let id: Uuid = row.get(0);
	let upload: Uuid = row.get(1);
	let token: i64 = row.get(2);
	let digest: Vec<u8> = row.get(3);
	if multipart_owner::manifest(&tx, upload).await.map_err(unavailable)? != digest {
		tx.execute("UPDATE multipart_handoff SET verify_until=NULL,reason='PendingManifest' WHERE id=$1", &[&id])
			.await
			.map_err(unavailable)?;
		crate::state::commit(tx).await.map_err(unavailable)?;
		return Ok(());
	}
	let rows = tx
		.query(
			"SELECT part_number,generation,size,logical_etag,md5,sha256,checksum FROM multipart_part WHERE upload_id=$1 AND current ORDER BY part_number LIMIT 10001",
			&[&upload],
		)
		.await
		.map_err(unavailable)?;
	if rows.len() > 10000 {
		return Err(s3s::s3_error!(SlowDown));
	}
	let parts = rows
		.iter()
		.map(|r| {
			Ok(Part {
				number: r.get(0),
				generation: r.get(1),
				size: r.get(2),
				etag: r.get(3),
				md5: r.get(4),
				sha256: r.get(5),
				checksum: r
					.get::<_, Option<serde_json::Value>>(6)
					.map(serde_json::from_value)
					.transpose()
					.map_err(unavailable)?,
			})
		})
		.collect::<S3Result<Vec<_>>>()?;
	let manifest = Manifest {
		upload,
		session_generation: row.get(6),
		revision: row.get(7),
		digest: digest.clone(),
		properties: serde_json::from_value(row.get(9)).map_err(unavailable)?,
		parts,
		anchors: row.get(8),
		operation: None,
		checksum: None,
	};
	let bucket: Uuid = row.get(4);
	let key = String::from_utf8(row.get(5)).map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)?;
	drop(db);
	let result = async {
		let sources = service.registry.sources(service, bucket).await?;
		let manifest=Arc::new(manifest);
		let anchors=sources.into_iter().filter(|source| manifest.anchors.contains(&source.id)).collect::<Vec<_>>();
		let mut checks=stream::iter(anchors.into_iter().map(|source|anchor(service.clone(),manifest.clone(),source,key.clone()))).buffer_unordered(2);
		let mut renew=tokio::time::interval_at(tokio::time::Instant::now()+Duration::from_secs(5),Duration::from_secs(5));
		loop {
			tokio::select! {
				result=checks.next()=>match result {
					Some(true)=>break,
					Some(false)=>{},
					None=>return Err(s3s::s3_error!(ServiceUnavailable)),
				},
				_=renew.tick()=>{
					let updated=service.pools.background.get().await.map_err(unavailable)?.execute("UPDATE multipart_handoff SET verify_until=clock_timestamp()+interval '15 seconds' WHERE id=$1 AND verify_owner=$2 AND verify_token=$3 AND state='granted' AND verify_until>clock_timestamp()", &[&id,&service.instance,&token]).await.map_err(unavailable)?;
					if updated!=1 {return Err(s3s::s3_error!(ServiceUnavailable));}
				}
			}
		}
		drop(checks);
		let mut db = service.pools.background.get().await.map_err(unavailable)?;
		let tx = db.transaction().await.map_err(unavailable)?;
		service.management.recovery.check(&*tx).await.map_err(unavailable)?;
		multipart_owner::accept(&tx, context, id, service.instance, token).await.map_err(unavailable)?;
		crate::state::commit(tx).await.map_err(unavailable)
	}
	.await;
	if result.is_err() {
		service.pools.background.get().await.map_err(unavailable)?.execute("UPDATE multipart_handoff SET verify_until=NULL,reason='NativeAnchorOrContextPending',retry_at=clock_timestamp()+interval '2 seconds' WHERE id=$1 AND verify_owner=$2 AND verify_token=$3 AND state='granted'",&[&id,&service.instance,&token]).await.map_err(unavailable)?;
	}
	result
}
