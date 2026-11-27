use super::database::Client;
use super::{Result, StateError, outbox, types::Event};
use deadpool_postgres::Transaction;
use std::sync::atomic::{AtomicBool, Ordering};
use uuid::Uuid;

pub struct BucketGuard<'a> {
	tx: Transaction<'a>,
	bucket: Uuid,
	revision: i64,
	reconstruction: bool,
	// An unfinished/failed/cancelled call keeps commit closed.
	incomplete: AtomicBool,
	// Overlap rejection is permanent: a sibling's success cannot clear it.
	poisoned: AtomicBool,
}
pub struct Requirement<'a> {
	pub feature: &'a str,
	pub operation: &'a str,
	pub evidence: &'a [String],
	pub event_id: Uuid,
}
pub struct Admission {
	pub binding: Uuid,
	pub source: Uuid,
	pub expected_revision: i64,
	pub config_generation: i64,
	pub credential_generation: i64,
	pub event_id: Uuid,
}

impl<'a> BucketGuard<'a> {
	pub fn transaction(&self) -> &tokio_postgres::Transaction<'a> {
		&self.tx
	}
	pub fn revision(&self) -> i64 {
		self.revision
	}
	pub async fn lock(client: &'a mut Client, bucket: Uuid) -> Result<Self> {
		Self::lock_inner(client, bucket, false).await
	}
	pub async fn lock_reconstruction(client: &'a mut Client, bucket: Uuid) -> Result<Self> {
		Self::lock_inner(client, bucket, true).await
	}
	async fn lock_inner(client: &'a mut Client, bucket: Uuid, reconstruction: bool) -> Result<Self> {
		let tx = client.transaction().await?;
		if reconstruction {
			tx.query_one("SELECT hydra.management_guard()", &[]).await?;
		}
		Self::for_admission(tx, bucket, reconstruction).await
	}
	pub(crate) async fn for_admission(tx: Transaction<'a>, bucket: Uuid, reconstruction: bool) -> Result<Self> {
		let row = tx
			.query_opt(
				"SELECT desired_revision::bigint FROM virtual_bucket WHERE id=$1 AND NOT deleted FOR UPDATE",
				&[&bucket],
			)
			.await?
			.ok_or(StateError::Conflict)?;
		Ok(Self {
			tx,
			bucket,
			revision: row.get(0),
			reconstruction,
			incomplete: AtomicBool::new(false),
			poisoned: AtomicBool::new(false),
		})
	}
	async fn supported(&self, source: Uuid, feature: &str, operation: &str, evidence: &[String]) -> Result<()> {
		let source_row = self
			.tx
			.query_opt(
				"SELECT config_generation,credential_id FROM source_connection WHERE id=$1 AND NOT deleted FOR SHARE",
				&[&source],
			)
			.await?
			.ok_or(StateError::Capability)?;
		let config_generation: i64 = source_row.get(0);
		let credential_generation = if let Some(id) = source_row.get::<_, Option<Uuid>>(1) {
			self.tx
				.query_one("SELECT generation FROM backend_credential WHERE profile_id=$1 FOR SHARE", &[&id])
				.await?
				.get::<_, i64>(0)
		} else {
			0
		};
		let rows=self.tx.query("SELECT evidence_level FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND feature=$4 AND operation=$5 AND state='supported' FOR SHARE", &[&source,&config_generation,&credential_generation,&feature,&operation]).await?;
		let found: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
		if evidence.is_empty() || evidence.iter().any(|v| !found.contains(v)) {
			return Err(StateError::Capability);
		}
		Ok(())
	}
	fn begin(&self) -> Result<()> {
		if self.poisoned.load(Ordering::SeqCst) || self.incomplete.swap(true, Ordering::SeqCst) {
			self.poisoned.store(true, Ordering::SeqCst);
			return Err(StateError::Conflict);
		}
		Ok(())
	}
	pub async fn require(&self, request: &Requirement<'_>) -> Result<()> {
		self.begin()?;
		let sources=self.tx.query("SELECT source_id FROM bucket_source WHERE bucket_id=$1 AND applied_state IN ('active','initializing','blocked') AND desired_enabled ORDER BY source_id FOR SHARE", &[&self.bucket]).await?;
		if sources.is_empty() {
			return Err(StateError::Capability);
		}
		for source in sources {
			self.supported(source.get(0), request.feature, request.operation, request.evidence).await?;
		}
		let old = self
			.tx
			.query_opt(
				"SELECT required_evidence FROM required_capability WHERE bucket_id=$1 AND feature=$2 AND operation=$3 AND reason='first_use'",
				&[&self.bucket, &request.feature, &request.operation],
			)
			.await?;
		let mut required = old.map(|r| r.get::<_, Vec<String>>(0)).unwrap_or_default();
		let before = required.clone();
		required.extend_from_slice(request.evidence);
		required.sort();
		required.dedup();
		if required == before {
			self.incomplete.store(false, Ordering::SeqCst);
			return Ok(());
		}
		self.tx.execute("INSERT INTO required_capability(bucket_id,feature,operation,required_evidence,reason,first_seen_revision) VALUES($1,$2,$3,$4,'first_use',$5) ON CONFLICT(bucket_id,feature,operation,reason) DO UPDATE SET required_evidence=excluded.required_evidence", &[&self.bucket,&request.feature,&request.operation,&required,&self.revision]).await?;
		self.tx
			.execute(
				"UPDATE virtual_bucket SET capability_generation=capability_generation+1 WHERE id=$1",
				&[&self.bucket],
			)
			.await?;
		let payload = serde_json::to_vec(
			&serde_json::json!({"schemaVersion":1,"bucketId":self.bucket,"feature":request.feature,"operation":request.operation,"requiredEvidence":required}),
		)
		.map_err(|_| StateError::Configuration)?;
		outbox::insert(
			&self.tx,
			&Event {
				id: request.event_id,
				producer: request.event_id,
				kind: "CapabilityRequirement",
				payload: &payload,
			},
		)
		.await?;
		self.incomplete.store(false, Ordering::SeqCst);
		Ok(())
	}
	pub async fn admit(&self, request: &Admission) -> Result<()> {
		self.admit_inner(request, false).await
	}
	pub async fn reconstruction_staging(&self) -> Result<bool> {
		if !self.reconstruction {
			return Ok(false);
		}
		Ok(self.tx.query_one("SELECT EXISTS(SELECT 1 FROM hydra.s3_reconstruction WHERE state='inert') AND NOT EXISTS(SELECT 1 FROM object_revision) AND NOT EXISTS(SELECT 1 FROM probe_run) AND NOT EXISTS(SELECT 1 FROM hydra.recovery_operation WHERE kind='s3_apply' AND phase NOT IN ('complete','failed'))", &[]).await?.get(0))
	}
	pub async fn stage_reconstruction(&self, request: &Admission) -> Result<()> {
		if !self.reconstruction_staging().await? {
			return Err(StateError::Conflict);
		}
		self.admit_inner(request, true).await
	}
	async fn admit_inner(&self, request: &Admission, staging: bool) -> Result<()> {
		self.begin()?;
		if request.expected_revision != self.revision {
			return Err(StateError::Conflict);
		}
		let source = self
			.tx
			.query_opt(
				"SELECT config_generation,credential_id FROM source_connection WHERE id=$1 AND NOT deleted FOR UPDATE",
				&[&request.source],
			)
			.await?
			.ok_or(StateError::Conflict)?;
		let credential_generation = if let Some(id) = source.get::<_, Option<Uuid>>(1) {
			self.tx
				.query_one("SELECT generation FROM backend_credential WHERE profile_id=$1 FOR SHARE", &[&id])
				.await?
				.get::<_, i64>(0)
		} else {
			0
		};
		if source.get::<_, i64>(0) != request.config_generation || credential_generation != request.credential_generation {
			return Err(StateError::Conflict);
		}
		if self
			.tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM bucket_source WHERE source_id=$1 AND desired_enabled)",
				&[&request.source],
			)
			.await?
			.get::<_, bool>(0)
		{
			return Err(StateError::Conflict);
		}
		for row in self
			.tx
			.query(
				"SELECT feature,operation,required_evidence FROM required_capability WHERE bucket_id=$1 AND NOT($2::boolean AND reason='policy')",
				&[&self.bucket, &staging],
			)
			.await?
		{
			self.supported(request.source, row.get(0), row.get(1), &row.get::<_, Vec<String>>(2)).await?;
		}
		let changed = self
			.tx
			.execute(
				"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state,admitted_capability_revision,mode_epoch)
				 SELECT $1,$2,$3,'initializing',CASE WHEN $5::boolean THEN NULL ELSE $4::bigint END,COALESCE(max(mode_epoch)+1,0)
				 FROM bucket_source WHERE source_id=$3
				 ON CONFLICT(bucket_id,source_id) WHERE NOT configuration_blocked
				 DO UPDATE SET desired_enabled=true,applied_state='initializing',mode_epoch=excluded.mode_epoch,
				 admitted_capability_revision=excluded.admitted_capability_revision,public_revision=gen_random_uuid(),
				 configuration_blocked=false,compatibility_blocked=false,compatibility_state=NULL,compatibility_reasons='[]'
				 WHERE bucket_source.id=excluded.id AND NOT bucket_source.desired_enabled AND bucket_source.applied_state='disabled'",
				&[&request.binding, &self.bucket, &request.source, &self.revision, &staging],
			)
			.await?;
		if changed != 1 {
			return Err(StateError::Conflict);
		}
		self.tx
			.execute("DELETE FROM inventory_job WHERE binding_id=$1 AND state='complete'", &[&request.binding])
			.await?;
		self.tx
			.execute(
				"UPDATE virtual_bucket SET desired_revision=desired_revision+1,capability_generation=capability_generation+1,inventory_complete=false WHERE id=$1",
				&[&self.bucket],
			)
			.await?;
		let payload = serde_json::to_vec(&serde_json::json!({"schemaVersion":1,"bucketId":self.bucket,"bindingId":request.binding,"sourceId":request.source}))
			.map_err(|_| StateError::Configuration)?;
		outbox::insert(
			&self.tx,
			&Event {
				id: request.event_id,
				producer: request.event_id,
				kind: "SourceAdmission",
				payload: &payload,
			},
		)
		.await?;
		self.incomplete.store(false, Ordering::SeqCst);
		Ok(())
	}
	pub async fn commit(self) -> Result<()> {
		if self.incomplete.load(Ordering::SeqCst) || self.poisoned.load(Ordering::SeqCst) {
			return Err(StateError::Conflict);
		}
		super::commit(self.tx).await
	}
}
