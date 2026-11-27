use super::{ObjectService, sources, state, unavailable};
use serde_json::Value;
use uuid::Uuid;

pub(super) async fn needs_refresh(service: &ObjectService, job: &state::Job, desired: &Value) -> s3s::S3Result<bool> {
	Ok(!service.pools.background.get().await.map_err(unavailable)?.query_one("SELECT EXISTS(SELECT 1 FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND operation='GetBucketVersioning' AND feature=$4 AND evidence_level='configuration_read' AND state='supported')", &[&job.source,&job.config,&job.credential,&if desired=="enabled" {"versioning_enabled"}else{"versioning_disabled"}]).await.map_err(unavailable)?.get::<_,bool>(0))
}

async fn promote_null_mappings(service: &ObjectService, job: &state::Job, native: &sources::Native) -> s3s::S3Result<()> {
	let mode = native
		.client
		.get_bucket_versioning()
		.bucket(&native.descriptor.bucket)
		.send()
		.await
		.map_err(unavailable)?;
	if mode.status().is_none_or(|s| s.as_str() != "Enabled") {
		return Ok(());
	}
	// An unversioned current object becomes the native null version. Preserve
	// its existing logical null revision before admitting any new versioned PUT.
	let mut after: Option<Vec<u8>> = None;
	loop {
		let mut db = service.pools.background.get().await.map_err(unavailable)?;
		let tx = db.transaction().await.map_err(unavailable)?;
		let valid=tx.query_opt("UPDATE native_policy_application a SET lease_until=clock_timestamp()+interval '60 seconds' FROM virtual_bucket v,source_connection s,backend_credential c,bucket_source b WHERE a.bucket_id=$1 AND a.source_id=$2 AND a.desired_revision=$3 AND a.lease_owner=$4 AND a.lease_token=$5 AND a.lease_until>clock_timestamp() AND v.id=a.bucket_id AND v.policy_revision=a.desired_revision AND s.id=a.source_id AND s.config_generation=$6 AND c.profile_id=s.credential_id AND c.generation=$7 AND b.bucket_id=a.bucket_id AND b.source_id=a.source_id AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted RETURNING a.source_id", &[&job.bucket,&job.source,&job.revision,&service.instance,&job.token,&job.config,&job.credential]).await.map_err(unavailable)?;
		if valid.is_none() {
			return Err(s3s::s3_error!(OperationAborted));
		}
		let rows=tx.query("SELECT h.key_bytes,p.revision_id,p.native_etag FROM object_head h JOIN replica_state p ON p.revision_id=h.head_revision_id AND p.source_id=$1 JOIN object_version v ON v.revision_id=p.revision_id AND v.removed_at IS NULL AND v.wire_version_id='null' WHERE h.bucket_id=$2 AND h.state='live' AND p.state='verified' AND p.native_version_id IS NULL AND ($3::bytea IS NULL OR h.key_bytes>$3) ORDER BY h.key_bytes LIMIT 1000 FOR UPDATE OF p", &[&job.source,&job.bucket,&after]).await.map_err(unavailable)?;
		let revisions: Vec<Uuid> = rows.iter().map(|r| r.get(1)).collect();
		if !revisions.is_empty() {
			tx.execute(
				"UPDATE replica_state SET native_version_id='null' WHERE source_id=$1 AND revision_id=ANY($2)",
				&[&job.source, &revisions],
			)
			.await
			.map_err(unavailable)?;
			tx.execute("INSERT INTO native_version_alias(id,revision_id,source_id,native_version_id,native_etag) SELECT gen_random_uuid(),p.revision_id,p.source_id,'null',p.native_etag FROM replica_state p WHERE p.source_id=$1 AND p.revision_id=ANY($2) AND NOT EXISTS(SELECT 1 FROM native_version_alias a WHERE a.revision_id=p.revision_id AND a.source_id=p.source_id AND a.native_version_id='null' AND a.state='verified')", &[&job.source,&revisions]).await.map_err(unavailable)?;
			if let Some(context) = service.management.peer_context {
				for revision in &revisions {
					crate::replication::capture::object(&tx, context, *revision, job.bucket)
						.await
						.map_err(unavailable)?;
				}
			}
		}
		after = rows.last().map(|r| r.get(0));
		crate::state::commit(tx).await.map_err(unavailable)?;
		if rows.len() < 1000 {
			break;
		}
	}
	Ok(())
}
pub(super) async fn refresh(service: &ObjectService, job: &state::Job, native: &sources::Native) -> s3s::S3Result<()> {
	promote_null_mappings(service, job, native).await?;
	let journal = sources::journal::Journal::start(service.pools.background.clone(), job.source, job.config, job.credential)
		.await
		.map_err(unavailable)?;
	let mut probe = sources::probe::Probe {
		native,
		journal: &journal,
		evidence: Vec::new(),
	};
	let result = async {
		let mode = probe.read_versioning().await?;
		let enabled = mode.status().is_some_and(|v| v.as_str()=="Enabled");
		if mode.status().is_some_and(|v|v.as_str()=="Suspended") {probe.safety().await?;probe.null_version_delete().await?;}
		journal.evidence("GetBucketVersioning", if enabled {"versioning_enabled"}else{"versioning_disabled"}, "supported", "configuration_read", "Explicit native policy readback; actual mode, not desired flag").await?;
		let history: bool = service.pools.background.get().await.map_err(|_|sources::Error::local("JournalUnavailable"))?.query_one("SELECT EXISTS(SELECT 1 FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND feature='history' AND operation='Versioning' AND state='supported' AND evidence_level='functional_positive_negative')", &[&job.source,&job.config,&job.credential]).await?.get(0);
		if enabled && !history {
			// No write probe under unknown/default retention. safety is read-only.
			probe.safety().await?;
			Box::pin(probe.history()).await?;
		}
		Ok::<_,sources::Error>(())
	}.await;
	let cleanup = probe.cleanup().await;
	result.map_err(unavailable)?;
	cleanup.map_err(unavailable)
}
