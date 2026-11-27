use super::{
	super::{
		ObjectService,
		conditions::TargetConditions,
		model::{MutationReceipt, unavailable},
		registry::Source,
	},
	manifest::Manifest,
	state,
};
use crate::state::types::Lease;
use s3s::{S3Request, S3Result, dto::*};
use uuid::Uuid;

pub struct Target {
	pub source: Source,
	pub native_upload: String,
	pub parts: Vec<aws_sdk_s3::types::CompletedPart>,
	pub conditions: TargetConditions,
	pub attempt: Uuid,
	pub checksum: Option<super::super::checksum::Value>,
}

pub async fn begin(
	service: &ObjectService,
	req: &S3Request<CompleteMultipartUploadInput>,
	manifest: &Manifest,
	lease: &Lease,
	targets: &mut [Target],
) -> S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	crate::state::operations::lock_lease(&tx, lease).await.map_err(unavailable)?;
	let auth = state::authorization(req)?;
	let session = state::lock(&tx, &auth, lease.bucket, &req.input.key, &req.input.upload_id, "multipart_write").await?;
	if session.closed {
		return Err(s3s::s3_error!(OperationAborted));
	}
	if session.generation != manifest.session_generation || !matches!(session.state.as_str(), "open" | "paused") {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let row=tx.query_one("SELECT acknowledged_manifest_revision,EXISTS(SELECT 1 FROM multipart_part_write w WHERE w.upload_id=$1 AND w.state IN ('receiving','validated')) FROM multipart_upload WHERE logical_upload_id=$1",&[&manifest.upload]).await.map_err(unavailable)?;
	if row.get::<_, i64>(0) != manifest.revision || row.get::<_, bool>(1) {
		return Err(s3s::s3_error!(OperationAborted));
	}
	for target in targets {
		let row = tx
			.query_opt(
				"SELECT generation,native_part_etags FROM multipart_source WHERE upload_id=$1 AND source_id=$2 AND native_upload_id=$3 AND state='open' FOR UPDATE",
				&[&manifest.upload, &target.source.id, &target.native_upload],
			)
			.await
			.map_err(unavailable)?
			.ok_or_else(|| s3s::s3_error!(OperationAborted))?;
		let mappings: serde_json::Value = row.get(1);
		for (part, native) in manifest.parts.iter().zip(&target.parts) {
			let map = &mappings[part.number.to_string()];
			if map["generation"] != part.generation || map["etag"].as_str() != native.e_tag() {
				return Err(s3s::s3_error!(OperationAborted));
			}
		}
		let evidence = serde_json::json!({"clientMultipart":manifest.upload,"manifest":manifest.parts,"size":manifest.size(),"etag":manifest.etag(),"properties":manifest.properties,"targetConditions":target.conditions,"logicalChecksum":manifest.checksum});
		target.attempt = Uuid::new_v4();
		tx.execute("INSERT INTO mutation_attempt(id,operation_id,source_id,attempt,lease_token,dispatch_token,expected_native_state,request_phase,verification_state,config_generation,credential_generation,worker_owner,worker_lease_until,native_upload_id,completion_authorized) VALUES($1,$2,$3,0,$4,$4,$5,'publish_armed','pending',$6,$7,$8,clock_timestamp()+interval '60 seconds',$9,true)",&[&target.attempt,&lease.operation,&target.source.id,&lease.token,&evidence,&target.source.config,&target.source.credential,&service.instance,&target.native_upload]).await.map_err(unavailable)?;
		tx.execute(
			"UPDATE mutation_attempt SET mpu_owner_epoch=$2 WHERE id=$1",
			&[&target.attempt, &session.owner_epoch],
		)
		.await
		.map_err(unavailable)?;
	}
	tx.execute("UPDATE multipart_upload SET state='completing',completion_manifest_digest=$2,completion_operation_id=$3,last_activity_at=clock_timestamp() WHERE logical_upload_id=$1",&[&manifest.upload,&manifest.digest,&lease.operation]).await.map_err(unavailable)?;
	state::commit(service, tx, manifest.upload, None).await
}

pub async fn reject_unused(service: &ObjectService, attempt: Uuid, token: i64) -> S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let row=tx.query_opt(
		"UPDATE mutation_attempt SET request_phase='rejected',completion_authorized=false,verification_state='terminal_error',native_result=jsonb_build_object('error','PreflightFailed'),updated_at=clock_timestamp() WHERE id=$1 AND dispatch_token=$2 AND worker_owner=$3 AND request_phase='publish_armed' RETURNING operation_id",
		&[&attempt,&token,&service.instance]).await.map_err(unavailable)?;
	if let Some(row) = row {
		return state::commit_operation(service, tx, row.get(0)).await;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}

pub async fn receipt(service: &ObjectService, operation: Uuid) -> S3Result<Option<MutationReceipt>> {
	let db = service.pools.foreground.get().await.map_err(unavailable)?;
	let row=db.query_opt("SELECT r.id,r.logical_etag,floor(extract(epoch FROM r.logical_last_modified))::bigint,CASE WHEN p.effective_versioning IN ('enabled','suspended') THEN v.wire_version_id END FROM operation o JOIN object_revision r ON r.id=o.result_revision_id JOIN bucket_policy p ON p.bucket_id=r.bucket_id LEFT JOIN object_version v ON v.revision_id=r.id WHERE o.id=$1",&[&operation]).await.map_err(unavailable)?;
	row.map(|r| {
		Ok(MutationReceipt {
			operation,
			revision: r.get(0),
			etag: r.get(1),
			modified: state::timestamp(r.get(2))?,
			version_id: r.get(3),
		})
	})
	.transpose()
}

pub async fn sync_session(service: &ObjectService, operation: Uuid) -> S3Result<()> {
	let db = service.pools.background.get().await.map_err(unavailable)?;
	let mut db = db;
	let tx = db.transaction().await.map_err(unavailable)?;
	// A committed operation is the durable idempotent result even if the process
	// died before updating the session projection.
	tx.execute("UPDATE multipart_upload u SET state='completed',result_revision_id=o.result_revision_id,last_activity_at=clock_timestamp() FROM operation o WHERE u.completion_operation_id=o.id AND o.id=$1 AND o.result_revision_id IS NOT NULL AND u.state='completing'",&[&operation]).await.map_err(unavailable)?;
	tx.execute("UPDATE multipart_source s SET state=CASE WHEN EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=$1 AND m.source_id=s.source_id AND m.native_upload_id=s.native_upload_id AND m.request_phase IN ('native_completed','completed')) THEN 'completed' WHEN s.native_upload_id IS NULL THEN 'cleanup_unknown' ELSE 'abort_pending' END,next_attempt_at=clock_timestamp(),updated_at=clock_timestamp() FROM multipart_upload u WHERE u.completion_operation_id=$1 AND u.logical_upload_id=s.upload_id AND u.state='completed' AND s.state NOT IN ('completed','aborted','rejected','abort_pending','cleanup_leased','cleanup_blocked') AND NOT EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=$1 AND m.source_id=s.source_id AND m.native_upload_id=s.native_upload_id AND m.request_phase IN ('publish_armed','publish_dispatched'))",&[&operation]).await.map_err(unavailable)?;
	tx.execute("UPDATE multipart_upload u SET cleanup_state='clean' WHERE u.completion_operation_id=$1 AND u.state='completed' AND NOT EXISTS(SELECT 1 FROM multipart_source s WHERE s.upload_id=u.logical_upload_id AND s.state NOT IN ('completed','aborted','rejected')) AND NOT EXISTS(SELECT 1 FROM multipart_part_write w JOIN multipart_part_native n ON n.write_id=w.id WHERE w.upload_id=u.logical_upload_id AND n.state IN ('dispatched','indeterminate'))",&[&operation]).await.map_err(unavailable)?;
	if let Some(row) = tx
		.query_opt("SELECT logical_upload_id FROM multipart_upload WHERE completion_operation_id=$1", &[&operation])
		.await
		.map_err(unavailable)?
	{
		return state::commit(service, tx, row.get(0), None).await;
	}
	crate::state::commit(tx).await.map_err(unavailable)
}
