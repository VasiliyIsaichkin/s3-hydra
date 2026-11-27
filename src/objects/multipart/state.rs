use super::super::{ObjectService, client_auth::Authorization, model::unavailable};
use s3s::{S3Result, dto::Timestamp};
use uuid::Uuid;

pub struct Session {
	pub id: Uuid,
	pub generation: i64,
	pub state: String,
	pub checksum: Option<super::super::checksum::Contract>,
	pub closed: bool,
	pub owner_epoch: i64,
}

pub async fn commit(service: &ObjectService, tx: deadpool_postgres::Transaction<'_>, upload: Uuid, part: Option<i32>) -> S3Result<()> {
	if let Some(context) = service.management.peer_context
		&& crate::replication::multipart_owner::permits(&*tx, upload, true).await.map_err(unavailable)?
	{
		crate::replication::capture_multipart::session(&tx, context, upload)
			.await
			.map_err(unavailable)?;
		if let Some(number) = part {
			crate::replication::capture_multipart::part_number(&tx, context, upload, number)
				.await
				.map_err(unavailable)?;
		}
	}
	crate::state::commit(tx).await.map_err(unavailable)
}
pub async fn capture_operation(service: &ObjectService, tx: &deadpool_postgres::Transaction<'_>, operation: Uuid) -> S3Result<()> {
	if let Some(context) = service.management.peer_context
		&& let Some(row) = tx
			.query_opt("SELECT logical_upload_id FROM multipart_upload WHERE completion_operation_id=$1", &[&operation])
			.await
			.map_err(unavailable)?
	{
		crate::replication::capture_multipart::session(tx, context, row.get(0))
			.await
			.map_err(unavailable)?;
	}
	Ok(())
}
pub async fn commit_operation(service: &ObjectService, tx: deadpool_postgres::Transaction<'_>, operation: Uuid) -> S3Result<()> {
	capture_operation(service, &tx, operation).await?;
	crate::state::commit(tx).await.map_err(unavailable)
}

pub async fn principal(tx: &deadpool_postgres::Transaction<'_>, auth: &Authorization, bucket: Uuid, permission: &str) -> S3Result<Uuid> {
	for check in &auth.checks {
		crate::management::keys::authorize_material(tx, auth.material, check.bucket, &check.operation)
			.await
			.map_err(crate::s3::auth::error)?;
	}
	crate::management::keys::authorize_material(tx, auth.material, bucket, permission)
		.await
		.map_err(crate::s3::auth::error)?;
	Ok(tx
		.query_one("SELECT principal_id FROM client_key_binding WHERE key_material_id=$1", &[&auth.material])
		.await
		.map_err(unavailable)?
		.get(0))
}

pub fn authorization<T>(req: &s3s::S3Request<T>) -> S3Result<Authorization> {
	req.extensions.get::<Authorization>().cloned().ok_or_else(|| s3s::s3_error!(AccessDenied))
}

pub async fn lock(tx: &deadpool_postgres::Transaction<'_>, auth: &Authorization, bucket: Uuid, key: &str, upload: &str, permission: &str) -> S3Result<Session> {
	let owner = principal(tx, auth, bucket, permission).await?;
	let id = Uuid::parse_str(upload).map_err(|_| s3s::s3_error!(NoSuchUpload))?;
	let row = tx
		.query_opt(
			"SELECT principal_id,generation,state,checksum_contract,dispatch_closed,owner_epoch FROM multipart_upload WHERE logical_upload_id=$1 AND bucket_id=$2 AND key_bytes=$3 FOR UPDATE",
			&[&id, &bucket, &key.as_bytes()],
		)
		.await
		.map_err(unavailable)?
		.ok_or_else(|| s3s::s3_error!(NoSuchUpload))?;
	if row.get::<_, Uuid>(0) != owner {
		return Err(s3s::s3_error!(AccessDenied));
	}
	if permission == "multipart_write" && !crate::replication::multipart_owner::permits(&**tx, id, true).await.map_err(unavailable)? {
		return Err(s3s::s3_error!(OperationAborted, "MultipartOwnedByOtherSite"));
	}
	Ok(Session {
		closed: row.get(4),
		owner_epoch: row.get(5),
		id,
		generation: row.get(1),
		state: row.get(2),
		checksum: row
			.get::<_, Option<serde_json::Value>>(3)
			.map(serde_json::from_value)
			.transpose()
			.map_err(unavailable)?,
	})
}

pub async fn finish_cleanup(service: &ObjectService, upload: Uuid) -> S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	tx.execute(
		"UPDATE multipart_upload u SET state=CASE WHEN state='aborting' THEN 'aborted' ELSE 'completed' END,cleanup_state='clean',last_activity_at=clock_timestamp() WHERE logical_upload_id=$1 AND state IN ('aborting','completed') AND NOT EXISTS(SELECT 1 FROM multipart_source s WHERE s.upload_id=u.logical_upload_id AND s.state NOT IN ('completed','aborted','rejected')) AND NOT EXISTS(SELECT 1 FROM multipart_part_write w JOIN multipart_part_native n ON n.write_id=w.id WHERE w.upload_id=u.logical_upload_id AND n.state IN ('dispatched','indeterminate'))", &[&upload]
	).await.map_err(unavailable)?;
	commit(service, tx, upload, None).await?;
	Ok(())
}

pub fn timestamp(seconds: i64) -> S3Result<Timestamp> {
	Timestamp::from_unix_seconds(seconds).map_err(unavailable)
}
