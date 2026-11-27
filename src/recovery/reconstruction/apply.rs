use super::{preview, verification};
use crate::{
	recovery::{operations::Lease, worker::Worker},
	state::{Result, StateError},
};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
	preview_id: Uuid,
	preview_revision: Uuid,
	confirm_unversioned_loss: bool,
	reason: String,
}

pub(super) async fn save(tx: &tokio_postgres::Transaction<'_>, lease: &Lease, stage: &str, cursor: Uuid) -> Result<()> {
	tx.execute(
		"UPDATE hydra.s3_recovery_apply SET stage=$2,cursor=$3 WHERE operation_id=$1",
		&[&lease.id, &stage, &cursor],
	)
	.await?;
	tx.execute("UPDATE hydra.recovery_operation SET phase='prepare',owner_instance=NULL,lease_until=NULL,progress=jsonb_build_object('stage',$2::text) WHERE id=$1 AND owner_instance=$3 AND lease_token=$4", &[&lease.id,&stage,&lease.worker,&lease.token]).await?;
	Ok(())
}
async fn begin(worker: &Worker, lease: &Lease) -> Result<()> {
	let r: Request = serde_json::from_value(lease.body.clone()).map_err(|_| StateError::Configuration)?;
	if r.reason.is_empty() || r.reason.len() > 1024 {
		return Err(StateError::Configuration);
	}
	let mut c = worker.management.recovery_pool.get().await?;
	let tx = c.transaction().await?;
	preview::lock(&tx, lease).await?;
	preview::check_inputs(&tx, r.preview_id).await?;
	let row = tx
		.query_one(
			"SELECT revision,state,generation FROM hydra.s3_recovery_preview WHERE id=$1 FOR UPDATE",
			&[&r.preview_id],
		)
		.await?;
	if row.get::<_, Uuid>(0) != r.preview_revision || row.get::<_, String>(1) != "ready" || row.get::<_, i64>(2) != lease.expected_generation {
		return Err(StateError::Peer("S3_RECOVERY_PREVIEW_STALE"));
	}
	let missing: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.s3_recovery_choice WHERE preview_id=$1 AND candidate_id IS NULL)",
			&[&r.preview_id],
		)
		.await?
		.get(0);
	let loss: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM hydra.s3_recovery_choice WHERE preview_id=$1 AND loss_required)",
			&[&r.preview_id],
		)
		.await?
		.get(0);
	if missing {
		return Err(StateError::Peer("S3_RECOVERY_CONFLICTS_PENDING"));
	}
	if loss && !r.confirm_unversioned_loss {
		return Err(StateError::Peer("S3_RECOVERY_LOSS_CONFIRMATION_REQUIRED"));
	}
	tx.execute(
		"INSERT INTO hydra.s3_recovery_apply(operation_id,preview_id,preview_revision,confirmed_loss,stage) VALUES($1,$2,$3,$4,'modes')",
		&[&lease.id, &r.preview_id, &r.preview_revision, &r.confirm_unversioned_loss],
	)
	.await?;
	tx.execute(
		"UPDATE hydra.s3_recovery_preview SET state='applying',revision=gen_random_uuid() WHERE id=$1",
		&[&r.preview_id],
	)
	.await?;
	save(&tx, lease, "modes", Uuid::nil()).await?;
	crate::state::commit(tx).await
}
pub(in crate::recovery) async fn step(worker: &Worker, lease: &Lease) -> Result<()> {
	if lease.phase == "queued" {
		return begin(worker, lease).await;
	}
	let pool = &worker.management.recovery_pool;
	let mut c = pool.get().await?;
	let tx = c.transaction().await?;
	preview::lock(&tx, lease).await?;
	let r = tx
		.query_one(
			"SELECT preview_id,stage,cursor FROM hydra.s3_recovery_apply WHERE operation_id=$1",
			&[&lease.id],
		)
		.await?;
	let preview: Uuid = r.get(0);
	let stage: String = r.get(1);
	let cursor: Uuid = r.get(2);
	preview::check_inputs(&tx, preview).await?;
	tx.commit().await?;
	drop(c);
	match stage.as_str() {
		"modes" => modes(worker, lease, preview, cursor).await,
		"revalidate" => revalidate(worker, lease, preview, cursor).await,
		"objects" => super::catalog::objects(worker, lease, preview, cursor).await,
		"heads" => super::catalog::heads(worker, lease, preview).await,
		"baseline" => super::baseline::step(worker, lease, preview, cursor).await,
		"finish" => finish(worker, lease, preview).await,
		_ => Err(StateError::Configuration),
	}
}
async fn modes(worker: &Worker, lease: &Lease, preview_id: Uuid, cursor: Uuid) -> Result<()> {
	let pool = &worker.management.recovery_pool;
	let c = pool.get().await?;
	let r = c
		.query_opt(
			"SELECT bucket_id,source_id,native_mode FROM hydra.s3_recovery_source WHERE preview_id=$1 AND source_id>$2 ORDER BY source_id LIMIT 1",
			&[&preview_id, &cursor],
		)
		.await?;
	drop(c);
	let mut last = Uuid::nil();
	if let Some(r) = r {
		last = r.get(1);
		let service = worker.objects.as_ref().ok_or(StateError::Peer("RECOVERY_OBJECT_SERVICE_REQUIRED"))?;
		let source = service
			.registry
			.recovery_source(service, r.get(0), last)
			.await
			.map_err(|_| StateError::Peer("S3_RECOVERY_SOURCE_UNAVAILABLE"))?;
		preview::rate(worker, last, false).await?;
		let read = source
			.native
			.client
			.get_bucket_versioning()
			.bucket(&source.native.descriptor.bucket)
			.send()
			.await
			.map_err(|_| StateError::Peer("S3_RECOVERY_SOURCE_UNAVAILABLE"))?;
		let mode = match read.status().map(|s| s.as_str()) {
			None => "never_enabled",
			Some("Enabled") => "enabled",
			Some("Suspended") => "suspended",
			_ => return Err(StateError::Peer("S3_RECOVERY_NATIVE_CHANGED")),
		};
		if mode != r.get::<_, String>(2) {
			return Err(StateError::Peer("S3_RECOVERY_NATIVE_CHANGED"));
		}
	}
	let mut c = pool.get().await?;
	let tx = c.transaction().await?;
	preview::lock(&tx, lease).await?;
	preview::check_inputs(&tx, preview_id).await?;
	save(&tx, lease, if last.is_nil() { "revalidate" } else { "modes" }, last).await?;
	crate::state::commit(tx).await
}
async fn revalidate(worker: &Worker, lease: &Lease, preview_id: Uuid, cursor: Uuid) -> Result<()> {
	let pool = &worker.management.recovery_pool;
	let c = pool.get().await?;
	let r=c.query_opt("SELECT id,bucket_id,source_id,key_bytes,native_version,delete_marker,native_etag,native_mtime_us,bytes_count,payload_sha256,properties FROM hydra.s3_recovery_candidate WHERE preview_id=$1 AND state='verified' AND id>$2 ORDER BY id LIMIT 1", &[&preview_id,&cursor]).await?;
	drop(c);
	let mut last = Uuid::nil();
	if let Some(r) = r {
		last = r.get(0);
		verification::revalidate(worker, &r).await?;
	}
	let mut c = pool.get().await?;
	let tx = c.transaction().await?;
	preview::lock(&tx, lease).await?;
	preview::check_inputs(&tx, preview_id).await?;
	save(&tx, lease, if last.is_nil() { "objects" } else { "revalidate" }, last).await?;
	crate::state::commit(tx).await
}
async fn finish(worker: &Worker, lease: &Lease, preview_id: Uuid) -> Result<()> {
	let mut c = worker.management.recovery_pool.get().await?;
	let tx = c.transaction().await?;
	// Inert reconstruction has no serving catalogue to replace. Bounded catalogue
	// pages are durable but remain inaccessible until this final atomic activation.
	tx.query_one("SELECT hydra.management_guard()", &[]).await?;
	preview::lock(&tx, lease).await?;
	preview::check_inputs(&tx, preview_id).await?;
	let buckets = tx
		.query(
			"SELECT bucket_id FROM hydra.s3_recovery_bucket WHERE preview_id=$1 ORDER BY bucket_id",
			&[&preview_id],
		)
		.await?;
	for r in buckets {
		let bucket: Uuid = r.get(0);
		tx.execute("UPDATE bucket_policy p SET effective_versioning=s.native_mode,versioning_mode=CASE WHEN s.native_mode='enabled' THEN 'on' ELSE 'off' END,import_existing_versions=b.import_history FROM (SELECT DISTINCT native_mode FROM hydra.s3_recovery_source WHERE preview_id=$1 AND bucket_id=$2) s,hydra.s3_recovery_bucket b WHERE p.bucket_id=$2 AND b.preview_id=$1 AND b.bucket_id=$2", &[&preview_id,&bucket]).await?;
		tx.execute("UPDATE source_connection s SET applied_connection=jsonb_build_object('endpoint',s.endpoint,'bucketName',s.bucket_name,'region',s.region,'addressingStyle',CASE WHEN s.addressing_style='path' THEN 'path' ELSE 'virtual_hosted' END,'verifyTls',true),applied_config_generation=s.config_generation,applied_credential_generation=c.generation FROM backend_credential c WHERE c.profile_id=s.credential_id AND s.id=ANY(SELECT source_id FROM hydra.s3_recovery_source WHERE preview_id=$1 AND bucket_id=$2)", &[&preview_id,&bucket]).await?;
		tx.execute(
			"UPDATE bucket_source SET applied_state='active' WHERE bucket_id=$1 AND desired_enabled",
			&[&bucket],
		)
		.await?;
		tx.execute("UPDATE virtual_bucket SET inventory_complete=true,state='active' WHERE id=$1", &[&bucket])
			.await?;
		if let Some(context) = worker.management.peer_context {
			crate::replication::config::capture(&tx, &worker.management.keyring, "buckets", bucket, Uuid::new_v4()).await?;
			crate::replication::config::capture(&tx, &worker.management.keyring, "bindings", bucket, Uuid::new_v4()).await?;
			for r in tx
				.query(
					"SELECT source_id FROM hydra.s3_recovery_source WHERE preview_id=$1 AND bucket_id=$2",
					&[&preview_id, &bucket],
				)
				.await?
			{
				crate::replication::capture::source(&tx, context, r.get(0)).await?;
			}
			crate::replication::capture::catalog(&tx, context, bucket).await?;
		}
	}
	tx.execute(
		"UPDATE hydra.s3_recovery_preview SET state='applied',revision=gen_random_uuid() WHERE id=$1",
		&[&preview_id],
	)
	.await?;
	tx.execute(
		"UPDATE hydra.s3_reconstruction SET state='applied',applied_at=clock_timestamp(),revision=gen_random_uuid() WHERE state='inert'",
		&[],
	)
	.await?;
	let n=tx.execute("UPDATE hydra.recovery_operation SET phase='complete',owner_instance=NULL,lease_until=NULL,progress=$4,revision=gen_random_uuid(),updated_at=clock_timestamp() WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp()", &[&lease.id,&lease.worker,&lease.token,&json!({"stage":"complete","previewId":preview_id})]).await?;
	if n != 1 {
		return Err(StateError::StaleLease);
	}
	crate::state::commit(tx).await?;
	let c = worker.management.recovery_pool.get().await?;
	worker.management.recovery.check(&**c).await
}
