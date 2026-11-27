use crate::{
	recovery::{
		operations::{self, Lease},
		worker::Worker,
	},
	state::{Result, StateError},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_postgres::{GenericClient, Transaction};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Request {
	pub buckets: Vec<Bucket>,
	pub reason: String,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Bucket {
	pub bucket_id: Uuid,
	pub policy: String,
	pub source_order: Vec<Uuid>,
	pub import_history: bool,
}

pub(super) async fn lock(tx: &Transaction<'_>, lease: &Lease) -> Result<()> {
	tx.query_one("SELECT hydra.management_guard()", &[]).await?;
	tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
	if tx
		.query_opt(
			"SELECT id FROM hydra.recovery_operation WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() FOR UPDATE",
			&[&lease.id, &lease.worker, &lease.token],
		)
		.await?
		.is_none()
	{
		return Err(StateError::StaleLease);
	}
	if tx.query_one("SELECT hydra.native_work_enabled()", &[]).await?.get::<_, bool>(0) {
		return Err(StateError::Peer("S3_RECONSTRUCTION_NOT_INERT"));
	}
	Ok(())
}
pub(super) async fn fingerprint<C: GenericClient + Sync>(tx: &C, bucket: Uuid) -> Result<Vec<u8>> {
	let row=tx.query_opt("SELECT sha256(convert_to(jsonb_build_array(v.desired_revision,v.policy_revision,p.versioning_mode,p.import_existing_versions,p.native_settings,(SELECT jsonb_agg(jsonb_build_array(b.source_id,b.desired_enabled,b.read_priority,b.mode_epoch,s.config_generation,s.deleted,c.generation,c.deleted,k.deleted,k.revoked_at,k.expires_at) ORDER BY b.source_id) FROM bucket_source b JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id JOIN key_material k ON k.id=c.key_material_id WHERE b.bucket_id=v.id))::text,'UTF8')) FROM virtual_bucket v JOIN bucket_policy p ON p.bucket_id=v.id WHERE v.id=$1 AND NOT v.deleted", &[&bucket]).await?.ok_or(StateError::Peer("S3_RECOVERY_BUCKET_CHANGED"))?;
	Ok(row.get(0))
}
pub(super) async fn check_inputs(tx: &Transaction<'_>, id: Uuid) -> Result<()> {
	let rows = tx
		.query(
			"SELECT bucket_id,config_hash FROM hydra.s3_recovery_bucket WHERE preview_id=$1 ORDER BY bucket_id",
			&[&id],
		)
		.await?;
	for r in rows {
		if fingerprint(tx, r.get(0)).await? != r.get::<_, Vec<u8>>(1) {
			return Err(StateError::Peer("S3_RECOVERY_PREVIEW_STALE"));
		}
	}
	Ok(())
}
async fn begin(worker: &Worker, lease: &Lease) -> Result<()> {
	let request: Request = serde_json::from_value(lease.body.clone()).map_err(|_| StateError::Peer("S3_RECOVERY_REQUEST"))?;
	if request.reason.is_empty() || request.reason.len() > 1024 || request.buckets.is_empty() || request.buckets.len() > 64 {
		return Err(StateError::Configuration);
	}
	let mut c = worker.management.recovery_pool.get().await?;
	let tx = c.transaction().await?;
	lock(&tx, lease).await?;
	if tx.query_one("SELECT EXISTS(SELECT 1 FROM object_revision)", &[]).await?.get::<_, bool>(0) {
		return Err(StateError::Peer("S3_RECOVERY_CATALOG_NOT_EMPTY"));
	}
	let mut buckets = std::collections::HashSet::new();
	let mut sources = std::collections::HashSet::new();
	tx.execute(
		"INSERT INTO hydra.s3_recovery_preview(id,generation,state) VALUES($1,$2,'scanning')",
		&[&lease.id, &lease.expected_generation],
	)
	.await?;
	for b in request.buckets {
		if b.bucket_id.is_nil()
			|| !buckets.insert(b.bucket_id)
			|| !matches!(b.policy.as_str(), "source_priority" | "native_last_modified" | "manual")
			|| b.source_order.is_empty()
			|| b.source_order.len() > 32
		{
			return Err(StateError::Configuration);
		}
		let actual = tx
			.query(
				"SELECT b.source_id FROM bucket_source b WHERE b.bucket_id=$1 AND b.desired_enabled",
				&[&b.bucket_id],
			)
			.await?;
		if actual.iter().any(|r| !b.source_order.contains(&r.get(0))) {
			return Err(StateError::Peer("S3_RECOVERY_SOURCE_SET_MISMATCH"));
		}
		for (rank, id) in b.source_order.iter().copied().enumerate() {
			if id.is_nil() || !sources.insert(id) {
				return Err(StateError::Configuration);
			}
			let row=tx.query_opt("SELECT s.config_generation,c.generation FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id JOIN key_material k ON k.id=c.key_material_id WHERE s.id=$1 AND NOT s.deleted AND NOT c.deleted AND NOT k.deleted AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at>clock_timestamp()) AND NOT EXISTS(SELECT 1 FROM bucket_source b WHERE b.source_id=s.id AND b.bucket_id<>$2 AND b.desired_enabled) FOR SHARE OF s,c,k", &[&id,&b.bucket_id]).await?.ok_or(StateError::Peer("S3_RECOVERY_SOURCE_UNAVAILABLE"))?;
			tx.execute("INSERT INTO bucket_source(id,bucket_id,source_id,read_priority,applied_state) VALUES(gen_random_uuid(),$1,$2,$3,'initializing') ON CONFLICT(bucket_id,source_id) WHERE NOT configuration_blocked DO NOTHING", &[&b.bucket_id,&id,&(rank as i32)]).await?;
			tx.execute(
				"INSERT INTO hydra.s3_recovery_source(preview_id,bucket_id,source_id,config_generation,credential_generation) VALUES($1,$2,$3,$4,$5)",
				&[&lease.id, &b.bucket_id, &id, &row.get::<_, i64>(0), &row.get::<_, i64>(1)],
			)
			.await?;
		}
		tx.execute(
			"INSERT INTO hydra.s3_recovery_bucket(preview_id,bucket_id,policy,source_order,import_history,config_hash) VALUES($1,$2,$3,$4,$5,$6)",
			&[
				&lease.id,
				&b.bucket_id,
				&b.policy,
				&b.source_order,
				&b.import_history,
				&fingerprint(&*tx, b.bucket_id).await?,
			],
		)
		.await?;
	}
	let configured: i64 = tx.query_one("SELECT count(*) FROM virtual_bucket WHERE NOT deleted", &[]).await?.get(0);
	if configured != buckets.len() as i64 {
		return Err(StateError::Peer("S3_RECOVERY_ALL_BUCKETS_REQUIRED"));
	}
	tx.execute(
		"UPDATE hydra.recovery_operation SET phase='prepare',owner_instance=NULL,lease_until=NULL,progress='{}' WHERE id=$1",
		&[&lease.id],
	)
	.await?;
	crate::state::commit(tx).await
}
pub(in crate::recovery) async fn step(worker: &Worker, lease: &Lease) -> Result<()> {
	if lease.phase == "queued" {
		return begin(worker, lease).await;
	}
	let pool = &worker.management.recovery_pool;
	let mut c = pool.get().await?;
	let tx = c.transaction().await?;
	lock(&tx, lease).await?;
	check_inputs(&tx, lease.id).await?;
	let state: String = tx
		.query_one("SELECT state FROM hydra.s3_recovery_preview WHERE id=$1", &[&lease.id])
		.await?
		.get(0);
	tx.commit().await?;
	drop(c);
	let more = match state.as_str() {
		"scanning" => super::listing::step(worker, lease).await?,
		"verifying" => super::verification::step(worker, lease).await?,
		"choosing" => super::choices::step(worker, lease).await?,
		"ready" | "conflicts" => {
			operations::advance(pool, lease, "complete", &json!({"previewId":lease.id})).await?;
			return Ok(());
		}
		_ => return Err(StateError::Peer("S3_RECOVERY_PREVIEW_STATE")),
	};
	if !more {
		let next = match state.as_str() {
			"scanning" => "verifying",
			"verifying" => "choosing",
			_ => return Err(StateError::Configuration),
		};
		pool.get()
			.await?
			.execute(
				"UPDATE hydra.s3_recovery_preview SET state=$2,revision=gen_random_uuid() WHERE id=$1",
				&[&lease.id, &next],
			)
			.await?;
	}
	operations::release(pool, lease).await
}
pub(super) async fn rate(worker: &Worker, source: Uuid, head: bool) -> Result<()> {
	let service = worker.objects.as_ref().ok_or(StateError::Peer("RECOVERY_OBJECT_SERVICE_REQUIRED"))?;
	crate::objects::observation::priority::yield_to_foreground(service).await;
	let mut c = worker.management.recovery_pool.get().await?;
	let tx = c.transaction().await?;
	tx.execute("INSERT INTO hydra.s3_recovery_rate(source_id) VALUES($1) ON CONFLICT DO NOTHING", &[&source])
		.await?;
	let field = if head { "head_after" } else { "list_after" };
	let gap = 1.0
		/ if head {
			service.observation.head_per_second as f64
		} else {
			service.observation.list_per_second as f64
		};
	let wait:f64=tx.query_one(&format!("UPDATE hydra.s3_recovery_rate SET {field}=GREATEST({field},clock_timestamp())+$2::double precision*interval '1 second' WHERE source_id=$1 RETURNING GREATEST(0,extract(epoch FROM {field}-clock_timestamp())::double precision-$2)"), &[&source,&gap]).await?.get(0);
	tx.commit().await?;
	drop(c);
	tokio::time::sleep(std::time::Duration::from_secs_f64(wait.max(0.0))).await;
	Ok(())
}
