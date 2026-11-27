use super::{
	super::{ObjectService, model::unavailable},
	part_state::{Facts, Write, refresh},
};
use s3s::S3Result;
use uuid::Uuid;

pub async fn record(service: &ObjectService, w: &Write, source: Uuid, result: Result<String, (bool, String)>, facts: Option<&Facts>) -> S3Result<bool> {
	// DispatchDenied has no native intent/result and must not fabricate one.
	if !matches!(&result,Err((_,code)) if code=="DispatchDenied") {
		let (phase, etag, error) = match &result {
			Ok(e) => ("received", Some(e.as_str()), None),
			Err((known, code)) => (if *known { "rejected" } else { "indeterminate" }, None, Some(code.as_str())),
		};
		crate::state::auxiliary_receipts::record(
			&service.pools.foreground,
			crate::state::auxiliary_receipts::Key {
				kind: "part",
				subject: w.id,
				source,
				ordinal: 0,
			},
			&serde_json::json!({"phase":phase,"etag":etag,"error":error,"sha256":facts.map(|f|&f.sha)}),
		)
		.await
		.map_err(unavailable)?;
	}
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let parent = tx
		.query_one(
			"SELECT state,generation,owner_epoch,owner_site_id FROM multipart_upload WHERE logical_upload_id=$1 FOR UPDATE",
			&[&w.upload],
		)
		.await
		.map_err(unavailable)?;
	let writable = matches!(parent.get::<_, String>(0).as_str(), "open" | "paused")
		&& parent.get::<_, i64>(1) == w.session_generation
		&& parent.get::<_, i64>(2) == w.owner_epoch
		&& parent.get::<_, Uuid>(3) == service.site;
	let row=tx.query_opt("SELECT n.state,n.previous_mapping,n.upload_generation,p.state FROM multipart_part_native n JOIN multipart_part_write p ON p.id=n.write_id WHERE n.write_id=$1 AND n.source_id=$2 FOR UPDATE OF n,p",&[&w.id,&source]).await.map_err(unavailable)?.ok_or_else(||s3s::s3_error!(OperationAborted))?;
	let generation: i64 = row.get(2);
	let active = matches!(row.get::<_, String>(3).as_str(), "validated" | "accepted");
	let (phase, etag, error, definitive) = match &result {
		Ok(etag) => ("received", Some(etag.as_str()), None, false),
		Err((known, code)) => (if *known { "rejected" } else { "indeterminate" }, None, Some(code.as_str()), *known),
	};
	if !crate::state::auxiliary_receipts::finalize_part(
		&tx,
		crate::state::auxiliary_receipts::Key {
			kind: "part",
			subject: w.id,
			source,
			ordinal: 0,
		},
		phase,
		etag,
		error,
	)
	.await
	.map_err(unavailable)?
	{
		return Ok(false);
	}
	let mut verified = false;
	if let (Ok(etag), Some(facts)) = (&result, facts) {
		if writable && active {
			let mapping = serde_json::json!({"generation":w.generation,"etag":etag,"size":w.length,"sha256":facts.sha});
			verified=tx.execute("UPDATE multipart_source SET native_part_etags=jsonb_set(native_part_etags,ARRAY[$3::text],$4),updated_at=clock_timestamp() WHERE upload_id=$1 AND source_id=$2 AND generation=$5 AND state='open' AND COALESCE((native_part_etags->$3::text->>'generation')::bigint,0)<=($4::jsonb->>'generation')::bigint",
				&[&w.upload,&source,&w.number.to_string(),&mapping,&generation]).await.map_err(unavailable)?==1;
		}
	} else if error == Some("NoSuchUpload") {
		// This disproves the whole UploadId, rather than just one attempted part.
		tx.execute("UPDATE multipart_source SET state='quarantined',native_part_etags='{}',last_error='NoSuchUpload',updated_at=clock_timestamp() WHERE upload_id=$1 AND source_id=$2 AND generation=$3 AND state='open'",&[&w.upload,&source,&generation]).await.map_err(unavailable)?;
	} else if definitive {
		if let Some(previous) = row.get::<_, Option<serde_json::Value>>(1) {
			tx.execute("UPDATE multipart_source s SET native_part_etags=jsonb_set(native_part_etags,ARRAY[$3::text],$4) WHERE upload_id=$1 AND source_id=$2 AND generation=$5 AND state='open' AND EXISTS(SELECT 1 FROM multipart_part p WHERE p.upload_id=s.upload_id AND p.part_number=$6 AND p.current AND p.generation=($4::jsonb->>'generation')::bigint)",&[&w.upload,&source,&w.number.to_string(),&previous,&generation,&w.number]).await.map_err(unavailable)?;
		}
	} else {
		tx.execute("UPDATE multipart_source SET state='quarantined',last_error='PartOutcomeUnknown',updated_at=clock_timestamp() WHERE upload_id=$1 AND source_id=$2 AND generation=$3 AND state='open'",&[&w.upload,&source,&generation]).await.map_err(unavailable)?;
	}
	if matches!(parent.get::<_, String>(0).as_str(), "aborting" | "aborted" | "completed") && (result.is_ok() || definitive) {
		// Abort cannot settle a request that was already in flight. Once its
		// terminal receipt arrives, repeat cleanup of the exact owned UploadId.
		tx.execute("UPDATE multipart_source SET state='abort_pending',next_attempt_at=clock_timestamp(),updated_at=clock_timestamp() WHERE upload_id=$1 AND source_id=$2 AND generation=$3 AND native_upload_id IS NOT NULL",&[&w.upload,&source,&generation]).await.map_err(unavailable)?;
		tx.execute(
			"UPDATE multipart_upload SET state=CASE WHEN state='completed' THEN 'completed' ELSE 'aborting' END,cleanup_state='pending' WHERE logical_upload_id=$1 AND state IN ('aborting','aborted','completed')",
			&[&w.upload],
		)
		.await
		.map_err(unavailable)?;
	}
	refresh(&tx, w.upload).await?;
	super::state::commit(service, tx, w.upload, Some(w.number)).await?;
	Ok(verified)
}

pub fn renew(service: std::sync::Arc<ObjectService>, w: Write) -> super::super::state::Renewal {
	super::super::state::Renewal(tokio::spawn(async move {
		loop {
			tokio::time::sleep(std::time::Duration::from_secs(10)).await;
			let Ok(db) = service.pools.foreground.get().await else { break };
			if db.execute("UPDATE multipart_part_write SET lease_until=clock_timestamp()+interval '60 seconds' WHERE id=$1 AND owner_instance=$2 AND state IN ('receiving','validated') AND lease_until>clock_timestamp()",&[&w.id,&w.owner]).await.ok()!=Some(1){break;}
		}
	}))
}

pub async fn reap(service: &ObjectService) -> S3Result<()> {
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let row=tx.query_opt("SELECT w.id,w.upload_id FROM multipart_part_write w WHERE hydra_mpu_owned(w.upload_id,true) AND w.lease_until<=clock_timestamp() AND (w.state IN ('receiving','validated') OR EXISTS(SELECT 1 FROM multipart_part_native n WHERE n.write_id=w.id AND n.state='dispatched')) ORDER BY w.lease_until LIMIT 1",&[]).await.map_err(unavailable)?;
	let Some(row) = row else { return Ok(()) };
	let id: Uuid = row.get(0);
	let upload: Uuid = row.get(1);
	// Match receipt/accept ordering: parent session, then write/native records.
	tx.query_one(
		"SELECT logical_upload_id FROM multipart_upload WHERE logical_upload_id=$1 FOR UPDATE",
		&[&upload],
	)
	.await
	.map_err(unavailable)?;
	if tx.query_opt("SELECT w.id FROM multipart_part_write w WHERE w.id=$1 AND w.lease_until<=clock_timestamp() AND (w.state IN ('receiving','validated') OR EXISTS(SELECT 1 FROM multipart_part_native n WHERE n.write_id=w.id AND n.state='dispatched')) FOR UPDATE OF w SKIP LOCKED",&[&id]).await.map_err(unavailable)?.is_none(){return Ok(());}
	// The expired metadata lease cannot prove a dispatched S3 request ended.
	tx.execute("UPDATE multipart_source s SET native_part_etags=jsonb_set(native_part_etags,ARRAY[w.part_number::text],n.previous_mapping) FROM multipart_part_native n,multipart_part_write w WHERE n.write_id=$1 AND w.id=n.write_id AND n.state='prepared' AND n.previous_mapping IS NOT NULL AND s.upload_id=$2 AND s.source_id=n.source_id AND s.generation=n.upload_generation AND s.state='open' AND EXISTS(SELECT 1 FROM multipart_part p WHERE p.upload_id=s.upload_id AND p.part_number=w.part_number AND p.current AND p.generation=(n.previous_mapping->>'generation')::bigint)",&[&id,&upload]).await.map_err(unavailable)?;
	tx.execute("UPDATE multipart_source s SET state='quarantined',last_error='ExpiredPartOwner',updated_at=clock_timestamp() FROM multipart_part_native n WHERE n.write_id=$1 AND n.state='dispatched' AND s.upload_id=$2 AND s.source_id=n.source_id AND s.generation=n.upload_generation AND s.state='open'",&[&id,&upload]).await.map_err(unavailable)?;
	tx.execute("UPDATE multipart_part_native SET state=CASE WHEN state='prepared' THEN 'rejected' ELSE 'indeterminate' END,last_error='ExpiredPartOwner',updated_at=clock_timestamp() WHERE write_id=$1 AND state IN ('prepared','dispatched')",&[&id]).await.map_err(unavailable)?;
	tx.execute(
		"UPDATE multipart_part_write SET state='failed' WHERE id=$1 AND state IN ('receiving','validated')",
		&[&id],
	)
	.await
	.map_err(unavailable)?;
	refresh(&tx, upload).await?;
	let number: i32 = tx
		.query_one("SELECT part_number FROM multipart_part_write WHERE id=$1", &[&id])
		.await
		.map_err(unavailable)?
		.get(0);
	super::state::commit(service, tx, upload, Some(number)).await
}
