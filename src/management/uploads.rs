use super::{ApiError, Result};
use serde_json::{Value, json};
use tokio_postgres::{GenericClient, Transaction};
use uuid::Uuid;

pub async fn get<C: GenericClient + Sync>(db: &C, id: Uuid) -> Result<Value> {
	let row=db.query_opt("SELECT bucket_id,owner_site_id,owner_epoch::text,dispatch_closed,state,generation::text,acknowledged_manifest_revision::text,transfer_id FROM multipart_upload WHERE logical_upload_id=$1",&[&id]).await?.ok_or(ApiError::new(404,"NotFound"))?;
	let transfer: Option<Uuid> = row.get(7);
	let mut result = json!({"id":id,"bucketId":row.get::<_,Uuid>(0),"ownerSiteId":row.get::<_,Uuid>(1),"ownerEpoch":row.get::<_,String>(2),"dispatchClosed":row.get::<_,bool>(3),"state":row.get::<_,String>(4),"revision":format!("e{}.g{}.m{}.{}",row.get::<_,String>(2),row.get::<_,String>(5),row.get::<_,String>(6),transfer.map_or_else(||"none".into(),|v|v.to_string()))});
	if let Some(transfer) = transfer {
		result["handoff"] = db
			.query_opt(
				"SELECT jsonb_build_object('id',id,'targetSiteId',to_site,'state',state,'reason',reason) FROM multipart_handoff WHERE id=$1",
				&[&transfer],
			)
			.await?
			.map_or(Value::Null, |r| r.get(0));
	}
	Ok(result)
}

pub async fn change(tx: &Transaction<'_>, upload: Uuid, body: &Value) -> Result<(u16, Value)> {
	super::validation::fields(body, &["targetSiteId", "reason"], &["targetSiteId", "reason"])?;
	super::validation::string(body, "reason", 1, 1024)?;
	let target = super::validation::id(body, "targetSiteId")?;
	let context = crate::replication::journal::context(tx).await?.ok_or(ApiError::new(409, "PeerModeRequired"))?;
	let id = crate::replication::multipart_owner::start(tx, context, upload, target).await.map_err(|_| {
		ApiError::new(409, "ResourceBusy").reason("Передачу начинает текущий владелец открытой загрузки; неизвестный исход не разрешает takeover".into())
	})?;
	crate::replication::capture_multipart::session(tx, context, upload).await?;
	tx.execute("INSERT INTO source_operation(id,bucket_id,kind,state,report) SELECT $1,bucket_id,'multipart_handoff','running',$3 FROM multipart_upload WHERE logical_upload_id=$2 ON CONFLICT DO NOTHING",&[&id,&upload,&json!({"uploadId":upload,"targetSiteId":target})]).await?;
	Ok((202, super::sources::operation(tx, id).await?))
}
