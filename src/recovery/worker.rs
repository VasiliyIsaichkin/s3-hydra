use super::{
	operations::{self, Lease},
	snapshot::{self, ExportRequest, Limits},
};
use crate::{
	management::Management,
	objects::ObjectService,
	replication::{SnapshotManifest, service::Service},
	state::{Result, StateError},
};
use prost::Message;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, Semaphore, watch};
use uuid::Uuid;
pub struct Worker {
	pub management: Arc<Management>,
	pub objects: Option<Arc<ObjectService>>,
	pub peer: Option<Service>,
	pub memory: Arc<Semaphore>,
	pub instance: Uuid,
}
impl Worker {
	pub async fn pending(&self) -> Result<bool> {
		if !self.management.recovery.permits_background() {
			return Ok(false);
		}
		let Ok(_memory) = self.memory.clone().try_acquire_many_owned(16 * 1024 * 1024) else {
			return Ok(false);
		};
		let pool = &self.management.recovery_pool;
		let maintained = snapshot::maintenance::step(pool).await? | super::schedule::tick(self).await?;
		let maintained = if let Some(context) = self.management.peer_context {
			maintained | super::merge::pending(pool, context, &self.management.keyring).await?
		} else {
			maintained
		};
		let Some(lease) = operations::claim(pool, self.instance).await? else {
			return Ok(maintained);
		};
		let pulse = Pulse::start(pool.clone(), &lease);
		let result = tokio::select! {value=self.execute(&lease)=>value,_=pulse.lost.notified()=>Err(StateError::StaleLease)};
		drop(pulse);
		if let Err(error) = result {
			let code = match &error {
				StateError::Peer(code) => *code,
				StateError::StaleLease => "RECOVERY_OWNER_CHANGED",
				StateError::Query(code) if code == "23505" => "RECOVERY_RESOURCE_BUSY",
				_ => "RECOVERY_STATE_UNAVAILABLE",
			};
			if code == "RECOVERY_RECONCILIATION_REQUIRED" && lease.phase == "checkpoint" {
				let mut progress = lease.progress.clone();
				if let Some(values) = progress.as_object_mut() {
					for field in ["s3Reconciled", "reconciliationGeneration", "dirtyCutoff"] {
						values.remove(field);
					}
				}
				operations::advance(pool, &lease, "reconcile", &progress).await?;
				operations::release(pool, &lease).await?;
				eprintln!(
					"{}",
					serde_json::json!({"event":"recovery_reconciliation_restarted","operationId":lease.id,"reason":code})
				);
				return Ok(true);
			}
			eprintln!(
				"{}",
				serde_json::json!({"event":"recovery_operation_deferred","operationId":lease.id,"phase":lease.phase,"reason":code,"failure":error.to_string()})
			);
			if code.starts_with("REMOTE_CHECKPOINT_")
				|| matches!(
					code,
					"RECOVERY_DECISION_STALE"
						| "RECOVERY_REMOTE_DECISION_REJECTED"
						| "RECOVERY_DONOR_CHANGED"
						| "RECOVERY_REPLACEMENT_REQUIRED"
						| "RECOVERY_JOURNAL_ROLLBACK"
						| "RECOVERY_JOURNAL_UNAVAILABLE"
						| "RECOVERY_JOURNAL_EPOCH_REQUIRED"
						| "RECOVERY_JOURNAL_OFFER_RECEIPT"
						| "S3_RECOVERY_PREVIEW_STALE"
						| "S3_RECOVERY_NATIVE_CHANGED"
						| "S3_RECOVERY_BUCKET_CHANGED"
						| "S3_RECOVERY_CATALOG_NOT_EMPTY"
				) {
				operations::fail(pool, &lease, code).await?;
			} else {
				let _ = operations::defer(pool, &lease, code, Duration::from_secs(30)).await;
			}
			return Err(error);
		}
		Ok(true)
	}
	async fn execute(&self, lease: &Lease) -> Result<()> {
		if matches!(lease.kind.as_str(), "rejoin_snapshot" | "rejoin_journal") || lease.kind == "snapshot_export" && lease.body["peerRequest"] == true {
			let mut db = self.management.recovery_pool.get().await?;
			let tx = db.transaction().await?;
			tx.query_one("SELECT pg_advisory_xact_lock_shared(3829910790)", &[]).await?;
			super::decision::check(&tx, lease.id, lease.remote.ok_or(StateError::Configuration)?).await?;
			tx.commit().await?;
		}
		match lease.kind.as_str() {
			"replacement" => super::replacement::step(self, lease).await,
			"s3_preview" => super::reconstruction::step(self, lease).await,
			"s3_apply" => super::reconstruction::apply_step(self, lease).await,
			"bootstrap" => super::bootstrap::step(self, lease).await,
			"rejoin_journal" if lease.phase == "queued" => super::journal_rejoin::start(self, lease).await,
			"snapshot_export" => self.export(lease).await,
			"rejoin_snapshot" | "rejoin_journal" if lease.phase == "checkpoint" => super::checkpoint::step(self, lease).await,
			"rejoin_snapshot" | "rejoin_journal" if lease.phase == "reconcile" => super::reconcile::step(self, lease).await,
			"rejoin_snapshot" | "rejoin_journal" if lease.phase == "catchup" => super::catchup::step(self, lease).await,
			"rejoin_snapshot" if lease.phase == "switch" => super::catchup::switch(self, lease).await,
			"rejoin_snapshot" if lease.phase == "overlay" => super::prepare::step(self, lease).await,
			"rejoin_snapshot" if matches!(lease.phase.as_str(), "queued" | "offer" | "transfer" | "verify") => super::transfer::step(self, lease).await,
			"compaction" => {
				let context = self.management.peer_context.ok_or(StateError::PeerBootstrapRequired)?;
				super::compaction::run_for_operation(
					&self.management.recovery_pool,
					context,
					100,
					self.management.recovery_options.safe_replay_retention,
					lease,
				)
				.await?;
				Ok(())
			}
			_ => {
				operations::advance(&self.management.recovery_pool, lease, "blocked", &serde_json::json!({})).await?;
				Err(StateError::Peer("RECOVERY_PHASE_UNAVAILABLE"))
			}
		}
	}
	async fn export(&self, lease: &Lease) -> Result<()> {
		if self
			.management
			.recovery_pool
			.get()
			.await?
			.query_one("SELECT EXISTS(SELECT 1 FROM hydra.peer_bootstrap_state WHERE phase<>'complete')", &[])
			.await?
			.get::<_, bool>(0)
		{
			return Err(StateError::Peer("PEER_BOOTSTRAP_BASELINE_PENDING"));
		}
		let pool = &self.management.recovery_pool;
		let context = self.management.peer_context.ok_or(StateError::PeerBootstrapRequired)?;
		let recipient = lease.remote.unwrap_or(context.site);
		let db = pool.get().await?;
		let known=db.query_opt("SELECT manifest_bytes FROM hydra.snapshot_manifest WHERE recovery_operation_id=$1 AND direction='export' AND lifecycle='complete' ORDER BY created_at DESC LIMIT 1",&[&lease.id]).await?;
		let active: i64 = db
			.query_one("SELECT active_generation FROM hydra.projection_state WHERE singleton", &[])
			.await?
			.get(0);
		drop(db);
		let manifest = if let Some(row) = known {
			SnapshotManifest::decode(row.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_MANIFEST_FORMAT"))?
		} else {
			if active != lease.expected_generation {
				return Err(StateError::Peer("RECOVERY_PROJECTION_CHANGED"));
			}
			operations::advance(pool, lease, "export", &serde_json::json!({})).await?;
			snapshot::export(
				pool,
				&ExportRequest {
					context,
					operation: lease.id,
					recipient,
					worker: lease.worker,
					limits: Limits {
						staging_bytes: self.management.recovery_options.staging_bytes,
						export_timeout: self.management.recovery_options.export_timeout,
						..Default::default()
					},
				},
			)
			.await?
		};
		let id = Uuid::from_slice(&manifest.snapshot_id).map_err(|_| StateError::Configuration)?;
		let grant = if recipient != context.site {
			Some(snapshot::grant::issue(pool, context, id, lease.id, recipient, lease.decision_generation).await?)
		} else {
			None
		};
		operations::advance(pool,lease,"complete",&serde_json::json!({"snapshotId":id,"grantId":grant,"completedCount":manifest.record_count.to_string(),"completedBytes":manifest.metadata_bytes.to_string(),"totalCount":manifest.record_count.to_string(),"totalBytes":manifest.metadata_bytes.to_string()})).await
	}
	pub async fn serve(self: Arc<Self>, wake: Arc<Notify>, mut shutdown: watch::Receiver<bool>) {
		loop {
			if *shutdown.borrow() {
				break;
			}
			let result = tokio::select! {_=shutdown.changed()=>break,value=self.pending()=>value};
			match result {
				Ok(true) => continue,
				Err(_) => eprintln!("recovery_operation_pending"),
				Ok(false) => {}
			}
			let delay = tokio::select! {_=shutdown.changed()=>break,value=operations::next_delay(&self.management.recovery_pool)=>value.unwrap_or(Duration::from_secs(30))};
			tokio::select! {_=shutdown.changed()=>break,_=wake.notified()=>{},_=tokio::time::sleep(delay)=>{}}
		}
	}
}
struct Pulse {
	task: tokio::task::JoinHandle<()>,
	lost: Arc<Notify>,
}
impl Pulse {
	fn start(pool: crate::state::database::Pool, lease: &Lease) -> Self {
		let lost = Arc::new(Notify::new());
		let notify = lost.clone();
		let id = lease.id;
		let worker = lease.worker;
		let token = lease.token;
		let task = tokio::spawn(async move {
			loop {
				tokio::time::sleep(Duration::from_secs(5)).await;
				let refreshed=async{let db=pool.get().await?;let n=db.execute("UPDATE hydra.recovery_operation SET lease_until=clock_timestamp()+interval '30 seconds' WHERE id=$1 AND owner_instance=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND phase NOT IN ('complete','failed')",&[&id,&worker,&token]).await?;Ok::<_,StateError>(n)}.await;
				if !matches!(refreshed, Ok(1)) {
					notify.notify_one();
					break;
				}
			}
		});
		Self { task, lost }
	}
}
impl Drop for Pulse {
	fn drop(&mut self) {
		self.task.abort();
	}
}
