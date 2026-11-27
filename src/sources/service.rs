use super::{Descriptor, Error, Native, Result, journal::Journal, probe::Probe};
use crate::management::Management;
use secrecy::SecretString;
use serde_json::{Value, json};
use uuid::Uuid;
pub async fn diagnose(state: &Management, source: Uuid, resume: Option<Uuid>) -> Result<Value> {
	let _lock = super::recovery::SourceLock::acquire(state, source).await?;
	diagnose_inner(state, source, resume, None).await
}
pub(crate) async fn diagnose_inner(state: &Management, source: Uuid, resume: Option<Uuid>, operation: Option<Uuid>) -> Result<Value> {
	let mut c = state.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
	if !c.query_one("SELECT hydra.native_work_enabled()", &[]).await?.get::<_, bool>(0) {
		return Err(Error::local("S3ReconstructionInert"));
	}
	let projection = c.projection_generation().ok_or(Error::local("ProjectionUnavailable"))?;
	let tx = c.transaction().await?;
	let r = tx
		.query_one(
			"SELECT endpoint,bucket_name,region,addressing_style,credential_id,config_generation FROM source_connection WHERE id=$1 AND NOT deleted FOR SHARE",
			&[&source],
		)
		.await?;
	let credential: Uuid = r.get(4);
	let pair = crate::management::keys::reveal(state, &tx, "credentials", credential)
		.await
		.map_err(|_| Error::local("CredentialUnavailable"))?;
	let generation = pair["generation"]
		.as_str()
		.and_then(|s| s.parse().ok())
		.ok_or(Error::local("CredentialUnavailable"))?;
	let d = Descriptor {
		endpoint: r.get(0),
		bucket: r.get(1),
		region: r.get(2),
		path_style: r.get::<_, String>(3) == "path",
	};
	let origin = d.tls_origin().ok_or_else(|| Error::local("InvalidEndpoint"))?;
	let ca = state.source_trust.iter().find(|(o, _)| o == &origin).map(|(_, pem)| pem.as_slice());
	let native = Native::new(
		&d,
		pair["accessKeyId"].as_str().ok_or(Error::local("CredentialUnavailable"))?,
		SecretString::from(pair["secretAccessKey"].as_str().ok_or(Error::local("CredentialUnavailable"))?),
		ca,
	)?;
	tx.commit().await?;
	drop(c);
	let native = native.controlled(state.backpressure.gate(source, projection, r.get(5), generation).await?);
	let journal = if let Some(run) = resume {
		let c = state.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
		let row = c
			.query_one("SELECT source_id,generation,credential_generation FROM probe_run WHERE id=$1", &[&run])
			.await?;
		if row.get::<_, Uuid>(0) != source || row.get::<_, i64>(1) != r.get::<_, i64>(5) {
			return Err(Error::local("ResumeGenerationChanged"));
		}
		Journal {
			pool: state.pool.clone(),
			run,
			source,
			config: r.get(5),
			// Cleanup may use repaired credentials of the same fixed source. Evidence
			// remains bound to the original generation; no capability is promoted.
			credential: row.get(2),
		}
	} else {
		Journal::start_for_operation(state.pool.clone(), source, r.get(5), generation, operation).await?
	};
	let mut probe = Probe {
		native: &native,
		journal: &journal,
		evidence: vec![],
	};
	let (before, snapshot_error) = if resume.is_none() {
		match super::snapshot::metadata(&native).await {
			Ok(value) => (Some(value), None),
			Err(error) => (None, Some(error)),
		}
	} else {
		(None, None)
	};
	let matrix = if let Some(error) = snapshot_error {
		Err(error)
	} else if resume.is_some() {
		Ok(())
	} else {
		probe.matrix().await
	};
	let cleanup = probe.cleanup().await;
	let after = super::snapshot::metadata(&native).await;
	let originals = before.as_ref().is_none_or(|b| after.as_ref().is_ok_and(|a| a == b));
	if resume.is_none() && before.is_some() && matrix.is_ok() && cleanup.is_ok() && originals {
		let mut c = state.pool.get().await.map_err(|_| Error::local("JournalUnavailable"))?;
		let applied = json!({"endpoint":d.endpoint,"bucketName":d.bucket,"region":d.region,"addressingStyle":if d.path_style{"path"}else{"virtual_hosted"},"verifyTls":true});
		let tx = c.transaction().await?;
		let updated=tx.execute("UPDATE source_connection SET applied_connection=$2,applied_config_generation=$3,applied_credential_generation=$4 WHERE id=$1 AND config_generation=$3 AND EXISTS(SELECT 1 FROM backend_credential WHERE profile_id=source_connection.credential_id AND generation=$4)",&[&source,&applied,&journal.config,&journal.credential]).await?;
		if updated == 1
			&& let Some(context) = crate::replication::journal::context(&tx)
				.await
				.map_err(|_| Error::local("JournalUnavailable"))?
		{
			crate::replication::capture::source(&tx, context, source)
				.await
				.map_err(|_| Error::local("JournalUnavailable"))?;
		}
		crate::state::commit(tx).await.map_err(|_| Error::local("JournalUnavailable"))?;
	}
	Ok(
		json!({"scope":if resume.is_some(){"cleanup_only"}else{"native_matrix"},"sourceId":source,"probeRunId":journal.run,"configGeneration":journal.config,"credentialGeneration":journal.credential,"status":if matrix.is_ok()&&cleanup.is_ok()&&originals{"PASS"}else{"FAIL"},"originalsBefore":before,"originalsAfter":after.ok(),"originalsMetadataUnchanged":before.as_ref().map(|_|originals),"matrixError":matrix.err().map(|e|json!({"code":e.code,"state":e.state})),"cleanupError":cleanup.as_ref().err().map(|e|json!({"code":e.code,"state":e.state})),"cleanup":if cleanup.is_ok(){"clean"}else{"pending"},"evidence":probe.evidence}),
	)
}
