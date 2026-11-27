use super::{apply, preview};
use crate::{
	recovery::{operations::Lease, worker::Worker},
	state::Result,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;
pub(super) async fn step(worker: &Worker, lease: &Lease, preview_id: Uuid, cursor: Uuid) -> Result<()> {
	let mut c = worker.management.recovery_pool.get().await?;
	let tx = c.transaction().await?;
	preview::lock(&tx, lease).await?;
	preview::check_inputs(&tx, preview_id).await?;
	let rows=tx.query("SELECT c.id,c.source_id,c.key_bytes,c.native_version,c.delete_marker,c.native_etag,c.native_mtime_us,c.bytes_count FROM hydra.s3_recovery_candidate c WHERE c.preview_id=$1 AND c.id>$2 ORDER BY c.id LIMIT 32", &[&preview_id,&cursor]).await?;
	for r in &rows {
		let id: Uuid = r.get(0);
		let key: Vec<u8> = r.get(2);
		let version: String = r.get(3);
		let marker: bool = r.get(4);
		let etag: Option<String> = r.get(5);
		let modified = r.get::<_, Option<i64>>(6).map(|v| v as f64 / 1_000_000.0);
		let size: i64 = r.get(7);
		let bytes = if version.is_empty() {
			serde_json::to_vec(&(&key, etag.as_deref().unwrap_or_default(), modified.unwrap_or(0.0), size))
		} else {
			serde_json::to_vec(&(&version, marker, &etag, modified.unwrap_or(0.0), size))
		}
		.map_err(|_| crate::state::StateError::Configuration)?;
		let fingerprint = Sha256::digest(bytes).to_vec();
		tx.execute("UPDATE hydra.s3_recovery_candidate SET native_fingerprint=$2 WHERE id=$1", &[&id, &fingerprint])
			.await?;
		tx.execute("INSERT INTO observed_object(source_id,key_bytes,native_version_id,observation_generation,observed_from,observed_until,mapped_revision,origin_time_kind,native_etag,native_mtime,bytes_count,fingerprint,candidate_state,delete_marker,native_latest,verified_digest) SELECT c.source_id,c.key_bytes,NULLIF(c.native_version,''),b.mode_epoch,p.created_at,clock_timestamp(),r.id,'native',c.native_etag,to_timestamp(0)+c.native_mtime_us*interval '1 microsecond',c.bytes_count,c.native_fingerprint,'baseline',c.delete_marker,c.native_latest,c.payload_sha256 FROM hydra.s3_recovery_candidate c JOIN hydra.s3_recovery_preview p ON p.id=c.preview_id JOIN bucket_source b ON b.source_id=c.source_id AND b.bucket_id=c.bucket_id LEFT JOIN object_revision r ON r.id=c.revision_id WHERE c.id=$1 ON CONFLICT(source_id,key_bytes,native_version_id,observation_generation) DO NOTHING", &[&id]).await?;
	}
	if rows.is_empty() {
		tx.execute("INSERT INTO observation_checkpoint(source_id,binding_id,config_generation,credential_generation,scan_id,baseline,mode_epoch,baseline_epoch,phase,stage,next_scan_at,next_run_at,last_success) SELECT b.source_id,b.id,s.config_generation,s.credential_generation,$1,'{\"schemaVersion\":1}',b.mode_epoch,b.mode_epoch,'idle','current',clock_timestamp()+b.scan_interval_seconds*interval '1 second',clock_timestamp()+b.scan_interval_seconds*interval '1 second',clock_timestamp() FROM hydra.s3_recovery_source s JOIN bucket_source b ON b.source_id=s.source_id AND b.bucket_id=s.bucket_id WHERE s.preview_id=$1 ON CONFLICT(source_id) DO UPDATE SET config_generation=excluded.config_generation,credential_generation=excluded.credential_generation,scan_id=excluded.scan_id,baseline=excluded.baseline,mode_epoch=excluded.mode_epoch,baseline_epoch=excluded.baseline_epoch,phase='idle',stage='current',next_scan_at=excluded.next_scan_at,next_run_at=excluded.next_run_at,last_success=excluded.last_success,lease_owner=NULL,lease_until=NULL,cursor=NULL,version_cursor=NULL,key_cursor=NULL", &[&preview_id]).await?;
	}
	apply::save(
		&tx,
		lease,
		if rows.is_empty() { "finish" } else { "baseline" },
		rows.last().map(|r| r.get(0)).unwrap_or(Uuid::nil()),
	)
	.await?;
	crate::state::commit(tx).await
}
