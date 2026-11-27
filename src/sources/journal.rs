use super::{Error, Result};
use crate::state::database::Pool;
use uuid::Uuid;
pub struct Journal {
	pub pool: Pool,
	pub run: Uuid,
	pub source: Uuid,
	pub config: i64,
	pub credential: i64,
}
impl Journal {
	pub async fn start(pool: Pool, source: Uuid, config: i64, credential: i64) -> Result<Self> {
		Self::start_for_operation(pool, source, config, credential, None).await
	}
	pub async fn start_for_operation(pool: Pool, source: Uuid, config: i64, credential: i64, operation: Option<Uuid>) -> Result<Self> {
		let run = Uuid::new_v4();
		let mut c = pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
		let tx = c.transaction().await?;
		let row=tx.query_one("SELECT s.config_generation,b.generation FROM source_connection s JOIN backend_credential b ON b.profile_id=s.credential_id WHERE s.id=$1 AND NOT s.deleted FOR SHARE OF s,b",&[&source]).await?;
		if row.get::<_, i64>(0) != config || row.get::<_, i64>(1) != credential {
			return Err(Error::local("GenerationChanged"));
		}
		tx.execute("INSERT INTO probe_run(id,source_id,generation,state,temporary_keys,upload_ids,version_ids,cleanup_status,credential_generation) VALUES($1,$2,$3,'running','{}','{}','{}','pending',$4)",&[&run,&source,&config,&credential]).await?;
		tx.execute("UPDATE probe_run SET operation_id=$2 WHERE id=$1", &[&run, &operation]).await?;
		tx.commit().await.map_err(|_| Error::local("JournalCommitUnknown"))?;
		Ok(Self {
			pool,
			run,
			source,
			config,
			credential,
		})
	}
	pub async fn key(&self) -> Result<String> {
		let key = Uuid::new_v4().to_string();
		self.register(&key).await?;
		Ok(key)
	}
	pub async fn register(&self, key: &str) -> Result<()> {
		Uuid::parse_str(key).map_err(|_| Error::local("InvalidProbeKey"))?;
		self.pool
			.get()
			.await
			.map_err(|_| Error::local("JournalUnavailable"))?
			.execute(
				"UPDATE probe_run SET temporary_keys=array_append(temporary_keys,$2) WHERE id=$1",
				&[&self.run, &key.as_bytes()],
			)
			.await?;
		Ok(())
	}
	pub async fn intent(&self, key: &str, operation: &str) -> Result<Uuid> {
		let id = Uuid::new_v4();
		let c = self.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
		let count=c.execute("INSERT INTO probe_intent(id,run_id,key,operation,state) SELECT $1,$2,$3,$4,'prepared' WHERE EXISTS(SELECT 1 FROM probe_run WHERE id=$2 AND $3=ANY(temporary_keys))",&[&id,&self.run,&key.as_bytes(),&operation]).await?;
		if count != 1 {
			return Err(Error::local("UnownedKey"));
		}
		Ok(id)
	}
	pub async fn result(&self, id: Uuid, version: Option<&str>, upload: Option<&str>, success: bool) -> Result<()> {
		self.pool
			.get()
			.await
			.map_err(|_| Error::local("JournalUnavailable"))?
			.execute(
				"UPDATE probe_intent SET state=$2,version_id=$3,upload_id=$4 WHERE id=$1 AND run_id=$5",
				&[&id, &if success { "completed" } else { "indeterminate" }, &version, &upload, &self.run],
			)
			.await?;
		Ok(())
	}
	pub async fn evidence(&self, operation: &str, feature: &str, state: &str, level: &str, reason: &str) -> Result<()> {
		let mut client = self.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
		let tx = client.transaction().await?;
		// Serialize replacement with admission's source SHARE lock. No S3 I/O in this transaction.
		tx.query_one("SELECT id FROM source_connection WHERE id=$1 FOR UPDATE", &[&self.source]).await?;
		if operation == "GetBucketVersioning"
			&& matches!(
				feature,
				"native_never_enabled" | "native_enabled" | "native_suspended" | "versioning_enabled" | "versioning_disabled"
			) {
			let group: &[&str] = if feature.starts_with("native_") {
				&["native_never_enabled", "native_enabled", "native_suspended"]
			} else {
				&["versioning_enabled", "versioning_disabled"]
			};
			tx.execute(
				"DELETE FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND operation=$4 AND feature=ANY($5)",
				&[&self.source, &self.config, &self.credential, &operation, &group],
			)
			.await?;
		}
		let probe_version = if feature == "null_version_delete" {
			"p09-null-delete-v1"
		} else if feature == "native_policy" {
			"p09-native-policy-v1"
		} else if operation == "MultipartChecksum" {
			"p08-checksum-stream-v1"
		} else if operation == "Versioning" || feature.starts_with("native_") {
			"p07-history-v1"
		} else {
			"m0-final-v1"
		};
		tx.execute(
			r#"INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,
		 evidence_level,verified_at,probe_version,reason) VALUES($1,$2,$3,$4,$5,$6,$7,clock_timestamp(),$9,$8)
		 ON CONFLICT(source_id,config_generation,credential_generation,feature,operation,evidence_level)
		 DO UPDATE SET state=excluded.state,verified_at=excluded.verified_at,reason=excluded.reason,probe_version=excluded.probe_version"#,
			&[
				&self.source,
				&self.config,
				&self.credential,
				&operation,
				&feature,
				&state,
				&level,
				&reason,
				&probe_version,
			],
		)
		.await?;
		crate::replication::capture::capability(&tx, self.source, self.config, self.credential, feature, operation, level)
			.await
			.map_err(|_| Error::local("JournalUnavailable"))?;
		tx.commit().await?;
		Ok(())
	}
}
