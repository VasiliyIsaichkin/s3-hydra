use super::{page::Page, unavailable};
use crate::objects::inventory::Job;
use deadpool_postgres::Transaction;
use serde_json::{Value, json};

/// The inventory page and observer reference are committed together. A mode
/// change invalidates inheritance; no second S3 walk is needed on the normal path.
pub(in crate::objects) async fn remember(
	tx: &Transaction<'_>,
	job: &Job,
	objects: Option<&[aws_sdk_s3::types::Object]>,
	more: bool,
	cursor: Option<&str>,
) -> s3s::S3Result<()> {
	let row=tx.query_opt("SELECT b.mode_epoch,b.observe_external,o.baseline,o.key_cursor FROM bucket_source b JOIN observation_checkpoint o ON o.binding_id=b.id WHERE b.id=$1 FOR UPDATE OF o",&[&job.binding]).await.map_err(unavailable)?;
	let Some(row) = row else {
		return Ok(());
	}; // Historical direct fixtures have no observer row.
	let epoch: i64 = row.get(0);
	let observe: bool = row.get(1);
	let marker: Value = row.get(2);
	let first = job.cursor.is_none() && !job.history;
	let coherent = job.observer_epoch == epoch && (first || (marker["inventoryOperation"] == job.operation.to_string() && marker["modeEpoch"] == epoch));
	let inherit = observe && coherent && objects.is_some();
	if inherit {
		let previous: Option<Vec<u8>> = if first { None } else { row.get(3) };
		let page = Page::new(objects.unwrap_or_default(), previous.as_deref(), 1000)?;
		page.remember(tx, job.source, epoch, job.operation, false).await?;
		let last = page.keys.last().cloned().or(previous);
		tx.execute(
			"UPDATE observation_checkpoint SET baseline=$2,scan_id=$3,key_cursor=$4,cursor=$5,phase='baseline' WHERE binding_id=$1",
			&[
				&job.binding,
				&json!({"schemaVersion":1,"inventoryOperation":job.operation,"modeEpoch":epoch}),
				&job.operation,
				&last,
				&cursor,
			],
		)
		.await
		.map_err(unavailable)?;
	}
	if !more {
		tx.execute("UPDATE observation_checkpoint o SET baseline_epoch=CASE WHEN $2 THEN $3::bigint ELSE NULL END,completed_scan_id=CASE WHEN $2 THEN $4::uuid ELSE NULL END,last_success=CASE WHEN $2 THEN clock_timestamp() ELSE NULL END,phase='idle',key_cursor=NULL,cursor=NULL,next_run_at=CASE WHEN $5 AND NOT $2 THEN clock_timestamp() ELSE clock_timestamp()+b.scan_interval_seconds*interval '1 second' END FROM bucket_source b WHERE o.binding_id=$1 AND b.id=o.binding_id",&[&job.binding,&inherit,&epoch,&job.operation,&observe]).await.map_err(unavailable)?;
		tx.execute(
			"UPDATE observation_checkpoint SET next_scan_at=next_run_at WHERE binding_id=$1",
			&[&job.binding],
		)
		.await
		.map_err(unavailable)?;
	}
	Ok(())
}
