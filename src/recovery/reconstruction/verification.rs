use super::preview;
use crate::{
	recovery::{operations::Lease, worker::Worker},
	state::{Result, StateError},
};
use uuid::Uuid;
fn io<T>(_: T) -> StateError {
	StateError::Peer("S3_RECOVERY_SOURCE_UNAVAILABLE")
}
pub(super) async fn revalidate(worker: &Worker, r: &tokio_postgres::Row) -> Result<()> {
	let service = worker.objects.as_ref().ok_or(StateError::Peer("RECOVERY_OBJECT_SERVICE_REQUIRED"))?;
	let source_id: Uuid = r.get(2);
	let source = service.registry.recovery_source(service, r.get(1), source_id).await.map_err(io)?;
	let key = String::from_utf8(r.get(3)).map_err(|_| StateError::Configuration)?;
	let version: String = r.get(4);
	preview::rate(worker, source_id, true).await?;
	if r.get::<_, bool>(5) {
		let response = source
			.native
			.client
			.head_object()
			.bucket(&source.native.descriptor.bucket)
			.key(&key)
			.version_id(&version)
			.send()
			.await;
		match response {
			Err(e)
				if e.raw_response().is_some_and(|r| {
					r.status().as_u16() == 405
						&& r.headers().get("x-amz-delete-marker") == Some("true")
						&& r.headers().get("x-amz-version-id") == Some(version.as_str())
				}) => {}
			Ok(_) => return Err(StateError::Peer("S3_RECOVERY_NATIVE_CHANGED")),
			Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 404) => return Err(StateError::Peer("S3_RECOVERY_NATIVE_CHANGED")),
			Err(_) => return Err(StateError::Peer("S3_RECOVERY_SOURCE_UNAVAILABLE")),
		}
	} else {
		let result = crate::objects::inventory::read_selected(&source, &key, service, (!version.is_empty()).then_some(version.as_str())).await;
		let (facts, etag, _, modified) = result.map_err(io)?;
		if facts.size != r.get::<_, i64>(8)
			|| Some(etag) != r.get::<_, Option<String>>(6)
			|| facts.sha256 != r.get::<_, Vec<u8>>(9)
			|| serde_json::to_value(&facts.properties).map_err(|_| StateError::Configuration)? != r.get::<_, serde_json::Value>(10)
			|| r.get::<_, Option<i64>>(7).is_some_and(|t| t / 1_000_000 != modified.floor() as i64)
		{
			return Err(StateError::Peer("S3_RECOVERY_NATIVE_CHANGED"));
		}
	}
	Ok(())
}
pub(super) async fn step(worker: &Worker, lease: &Lease) -> Result<bool> {
	let pool = &worker.management.recovery_pool;
	let c = pool.get().await?;
	let row=c.query_opt("SELECT c.id,c.bucket_id,c.source_id,c.key_bytes,c.native_version,c.delete_marker,c.native_etag,c.native_mtime_us,c.bytes_count,c.native_latest,b.import_history FROM hydra.s3_recovery_candidate c JOIN hydra.s3_recovery_bucket b ON b.preview_id=c.preview_id AND b.bucket_id=c.bucket_id WHERE c.preview_id=$1 AND c.state='listed' ORDER BY c.id LIMIT 1", &[&lease.id]).await?;
	let Some(r) = row else {
		return Ok(false);
	};
	drop(c);
	let id: Uuid = r.get(0);
	let bucket: Uuid = r.get(1);
	let source_id: Uuid = r.get(2);
	let key = String::from_utf8(r.get(3)).map_err(|_| StateError::Configuration)?;
	let version: String = r.get(4);
	let marker: bool = r.get(5);
	let ignored = !r.get::<_, bool>(9) && !r.get::<_, bool>(10);
	let service = worker.objects.as_ref().ok_or(StateError::Peer("RECOVERY_OBJECT_SERVICE_REQUIRED"))?;
	let source = service.registry.recovery_source(service, bucket, source_id).await.map_err(io)?;
	let facts = if ignored {
		None
	} else if marker {
		preview::rate(worker, source_id, true).await?;
		let result = source
			.native
			.client
			.head_object()
			.bucket(&source.native.descriptor.bucket)
			.key(&key)
			.version_id(&version)
			.send()
			.await;
		if !result.is_err_and(|e| {
			e.raw_response().is_some_and(|r| {
				r.status().as_u16() == 405
					&& r.headers().get("x-amz-delete-marker") == Some("true")
					&& r.headers().get("x-amz-version-id") == Some(version.as_str())
			})
		}) {
			return Err(StateError::Peer("S3_RECOVERY_MARKER_UNCONFIRMED"));
		}
		None
	} else {
		preview::rate(worker, source_id, true).await?;
		let (facts, etag, native, modified) =
			crate::objects::inventory::read_selected(&source, &key, service, (!version.is_empty()).then_some(version.as_str()))
				.await
				.map_err(io)?;
		if facts.size != r.get::<_, i64>(8)
			|| Some(etag) != r.get::<_, Option<String>>(6)
			|| !version.is_empty() && native.as_deref() != Some(&version)
			|| r.get::<_, Option<i64>>(7).is_some_and(|t| t / 1_000_000 != modified.floor() as i64)
		{
			return Err(StateError::Peer("S3_RECOVERY_NATIVE_CHANGED"));
		}
		Some(facts)
	};
	let mut c = pool.get().await?;
	let tx = c.transaction().await?;
	preview::lock(&tx, lease).await?;
	preview::check_inputs(&tx, lease.id).await?;
	let hash = facts.as_ref().map(|v| v.sha256.clone());
	let etag = facts.as_ref().map(|v| v.etag.clone());
	let properties = facts
		.as_ref()
		.map(|v| serde_json::to_value(&v.properties))
		.transpose()
		.map_err(|_| StateError::Configuration)?;
	if properties.as_ref().is_some_and(|v| v.to_string().len() > 128 * 1024) {
		return Err(StateError::Peer("S3_RECOVERY_METADATA_LIMIT"));
	}
	tx.execute(
		"UPDATE hydra.s3_recovery_candidate SET state=$2,payload_sha256=$3,logical_etag=$4,properties=$5 WHERE id=$1 AND state='listed'",
		&[&id, &if ignored { "ignored" } else { "verified" }, &hash, &etag, &properties],
	)
	.await?;
	crate::state::commit(tx).await?;
	Ok(true)
}
