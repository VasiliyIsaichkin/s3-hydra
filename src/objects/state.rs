use super::{
	ObjectService,
	model::{MutationReceipt, PayloadFacts, VerifiedReplica, unavailable},
};
use crate::state::{
	operations,
	types::{Event, Lease, ObjectKey, OperationKind, Prepare},
};
use uuid::Uuid;

pub async fn prepare(service: &ObjectService, bucket: Uuid, key: &str, request_digest: [u8; 32]) -> s3s::S3Result<Lease> {
	prepare_kind(service, bucket, key, request_digest, OperationKind::Put).await
}
pub async fn prepare_kind(service: &ObjectService, bucket: Uuid, key: &str, request_digest: [u8; 32], kind: OperationKind) -> s3s::S3Result<Lease> {
	prepare_inner(service, bucket, key, request_digest, kind, false).await
}
pub async fn prepare_body(service: &ObjectService, bucket: Uuid, key: &str, digest: [u8; 32]) -> s3s::S3Result<Lease> {
	prepare_inner(service, bucket, key, digest, OperationKind::Put, true).await
}
async fn prepare_inner(service: &ObjectService, bucket: Uuid, key: &str, request_digest: [u8; 32], kind: OperationKind, body: bool) -> s3s::S3Result<Lease> {
	let db = service.pools.foreground.get().await.map_err(unavailable)?;
	let parents = operations::parents(&**db, bucket, key.as_bytes()).await.map_err(unavailable)?;
	drop(db);
	let request = Prepare {
		id: Uuid::new_v4(),
		bucket,
		key: ObjectKey::new(key.as_bytes().to_vec()).map_err(unavailable)?,
		site: service.site,
		owner: service.instance,
		kind,
		request_digest,
		expected_parents: parents,
	};
	let prepared = if body {
		crate::state::body_leases::prepare(&service.pools.foreground, &request).await
	} else {
		operations::prepare(&service.pools.foreground, &request, 60_000).await
	};
	let lease = prepared.map_err(|e| match e {
		crate::state::StateError::StaleLease | crate::state::StateError::Conflict => {
			s3s::s3_error!(OperationAborted)
		}
		_ => unavailable(e),
	})?;
	Ok(lease)
}
pub async fn attempt(service: &ObjectService, lease: &Lease, source: &super::registry::Source) -> s3s::S3Result<Uuid> {
	attempt_scoped(service, lease, source, None, None).await
}

pub(crate) async fn attempt_scoped(
	service: &ObjectService,
	lease: &Lease,
	source: &super::registry::Source,
	scope: Option<(Uuid, i64)>,
	job: Option<&crate::state::types::JobLease>,
) -> s3s::S3Result<Uuid> {
	let id = Uuid::new_v4();
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	if db.projection_generation() != Some(source.projection) {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let tx = db.transaction().await.map_err(unavailable)?;
	if !super::observation::authority::scope_guard(&tx, scope).await? {
		return Err(s3s::s3_error!(OperationAborted));
	}
	if !crate::state::body_leases::lock(&tx, lease).await.map_err(unavailable)? {
		operations::lock_lease(&tx, lease).await.map_err(unavailable)?;
	}
	tx.execute("INSERT INTO mutation_attempt(id,operation_id,source_id,attempt,lease_token,dispatch_token,expected_native_state,request_phase,verification_state,config_generation,credential_generation,worker_owner,worker_lease_until) SELECT $1,$2,$3,COALESCE(max(attempt)+1,0),$4,$8,'{}','prepared','pending',$5,$6,$7,clock_timestamp()+interval '60 seconds' FROM mutation_attempt WHERE operation_id=$2 AND source_id=$3", &[&id,&lease.operation,&source.id,&lease.token,&source.config,&source.credential,&lease.owner,&lease.dispatch_token]).await.map_err(unavailable)?;
	let job_id = job.map(|j| j.id);
	tx.execute("UPDATE mutation_attempt m SET peer_background_guard=j.work_origin IN ('peer_resolution','authoritative_restore'),selection_guard=CASE WHEN j.kind='select_current' OR (j.kind<>'delete_version' AND NOT EXISTS(SELECT 1 FROM object_version v WHERE v.revision_id=j.revision_id AND v.removed_at IS NULL)) THEN j.revision_id END FROM repair_job j JOIN operation o ON o.result_revision_id=j.revision_id WHERE m.id=$1 AND o.id=m.operation_id AND j.destination_source_id=m.source_id AND j.state='leased' AND j.lease_owner=$2 AND ($3::uuid IS NULL OR j.id=$3)",&[&id,&service.instance,&job_id]).await.map_err(unavailable)?;
	if let Some(job) = job {
		let count=tx.execute("UPDATE mutation_attempt m SET repair_job_id=j.id,repair_job_token=j.lease_token FROM repair_job j JOIN operation o ON o.result_revision_id=j.revision_id WHERE m.id=$1 AND j.id=$2 AND j.lease_owner=$3 AND j.lease_token=$4 AND j.state='leased' AND j.lease_until>clock_timestamp() AND o.id=m.operation_id AND j.destination_source_id=m.source_id",&[&id,&job.id,&job.owner,&job.token]).await.map_err(unavailable)?;
		if count != 1 {
			return Err(s3s::s3_error!(OperationAborted));
		}
	}
	if let Some((binding, epoch)) = scope {
		tx.execute(
			"UPDATE mutation_attempt SET observation_binding=$2,observation_epoch=$3 WHERE id=$1",
			&[&id, &binding, &epoch],
		)
		.await
		.map_err(unavailable)?;
	}
	crate::state::commit(tx).await.map_err(unavailable)?;
	Ok(id)
}
pub async fn phase(service: &ObjectService, id: Uuid, phase: &str, upload: Option<&str>) -> s3s::S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	service.management.recovery.check(&*tx).await.map_err(unavailable)?;
	if matches!(phase, "create_dispatched" | "publish_armed" | "publish_dispatched") {
		crate::replication::materialize::guard(&tx, id)
			.await
			.map_err(|_| s3s::s3_error!(OperationAborted))?;
	}

	let current = tx
		.query_opt(
			r#"SELECT l.token,m.observation_binding
		   FROM object_lease l
		   JOIN mutation_attempt m ON m.operation_id=l.operation_id AND m.lease_token=l.token
		   WHERE m.id=$1 AND l.owner_instance=$2 AND l.expires_at>clock_timestamp()
		     AND ($3='aborted' OR m.dispatch_token=l.token OR EXISTS(
		       SELECT 1 FROM object_finalization f WHERE f.operation_id=m.operation_id AND f.lease_token=l.token))
		   FOR UPDATE OF l"#,
			&[&id, &service.instance, &phase],
		)
		.await
		.map_err(unavailable)?;
	if matches!(phase, "publish_armed" | "create_dispatched")
		&& current.as_ref().is_some_and(|r| r.get::<_, Option<Uuid>>(1).is_some())
		&& !super::observation::authority::attempt_guard(&tx, id).await?
	{
		crate::state::commit(tx).await.map_err(unavailable)?;
		return Err(s3s::s3_error!(OperationAborted));
	}
	let body = if matches!(phase, "create_dispatched" | "rejected" | "aborted") {
		tx.query_opt(
			r#"SELECT b.operation_id FROM object_body_lease b JOIN mutation_attempt m ON m.operation_id=b.operation_id
		 WHERE m.id=$1 AND b.owner_instance=$2 AND b.token=m.dispatch_token AND b.state='uploading'
		 AND b.expires_at>clock_timestamp() FOR UPDATE OF b"#,
			&[&id, &service.instance],
		)
		.await
		.map_err(unavailable)?
		.is_some()
	} else {
		false
	};
	if current.is_none() && !body {
		return Err(s3s::s3_error!(OperationAborted));
	}

	let changed=tx.execute("UPDATE mutation_attempt SET request_phase=$2,native_upload_id=COALESCE($3,native_upload_id),worker_lease_until=CASE WHEN $2='publish_armed' THEN clock_timestamp()+interval '60 seconds' ELSE worker_lease_until END,updated_at=clock_timestamp() WHERE id=$1", &[&id,&phase,&upload]).await.map_err(unavailable)?;
	if changed != 1 {
		return Err(s3s::s3_error!(OperationAborted));
	}
	crate::state::commit(tx).await.map_err(unavailable)
}
pub async fn failed(service: &ObjectService, lease: &Lease) -> s3s::S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	if !crate::state::body_leases::lock(&tx, lease).await.map_err(unavailable)? {
		operations::lock_lease(&tx, lease).await.map_err(unavailable)?;
	}
	tx.execute(
		"UPDATE object_body_lease SET state='failed',expires_at=clock_timestamp() WHERE operation_id=$1 AND state='uploading'",
		&[&lease.operation],
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE operation SET state='failed',record_version=record_version+1,updated_at=clock_timestamp() WHERE id=$1 AND state IN ('prepared','indeterminate')",
		&[&lease.operation],
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp(),phase='failed' WHERE operation_id=$1 AND token=$2",
		&[&lease.operation, &lease.token],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}
pub async fn ready(service: &ObjectService, id: Uuid, facts: &PayloadFacts, conditions: &super::conditions::TargetConditions) -> s3s::S3Result<()> {
	let evidence = serde_json::json!({"size":facts.size,"sha256":facts.sha256,"etag":facts.etag,"properties":facts.properties,"targetConditions":conditions});
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let operation: Uuid = tx
		.query_one("SELECT operation_id FROM mutation_attempt WHERE id=$1", &[&id])
		.await
		.map_err(unavailable)?
		.get(0);
	super::client_auth::check(&tx, operation).await?;
	tx.execute(
		"UPDATE mutation_attempt SET expected_native_state=$2,updated_at=clock_timestamp() WHERE id=$1",
		&[&id, &evidence],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}
pub struct Renewal(pub(super) tokio::task::JoinHandle<()>);
impl Drop for Renewal {
	fn drop(&mut self) {
		self.0.abort();
	}
}
pub fn renew(service: std::sync::Arc<ObjectService>, lease: Lease) -> Renewal {
	Renewal(tokio::spawn(async move {
		loop {
			tokio::time::sleep(std::time::Duration::from_secs(20)).await;
			if operations::renew(&service.pools.foreground, &lease, 60_000).await.is_err() {
				break;
			}
		}
	}))
}
pub async fn completed(service: &ObjectService, lease: &Lease, facts: &PayloadFacts, copy: &VerifiedReplica) -> s3s::S3Result<()> {
	let receipt = serde_json::json!({"facts":facts,"nativeEtag":copy.native_etag,"nativeVersion":copy.native_version});
	crate::state::native_receipts::record(&service.pools.foreground, copy.attempt, lease.operation, copy.source, "put", &receipt)
		.await
		.map_err(unavailable)?;
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	// A terminal native receipt is evidence, not authority over the logical head.
	// Its immutable dispatch identity survives a resolver lease handoff.
	if let Some(token) = copy.verification_token {
		let valid = tx
			.query_opt(
				"SELECT id FROM mutation_attempt WHERE id=$1 AND verify_token=$2 AND verify_until>clock_timestamp() FOR UPDATE",
				&[&copy.attempt, &token],
			)
			.await
			.map_err(unavailable)?;
		if valid.is_none() {
			return Err(s3s::s3_error!(OperationAborted));
		}
	}
	let row=tx.query_opt("SELECT expected_native_state,request_phase,native_result FROM mutation_attempt WHERE id=$1 AND operation_id=$2 AND dispatch_token=$3 AND source_id=$4 AND config_generation=$5 AND credential_generation=$6 AND request_phase IN ('publish_dispatched','native_completed') FOR UPDATE", &[&copy.attempt,&lease.operation,&lease.dispatch_token,&copy.source,&copy.config_generation,&copy.credential_generation]).await.map_err(unavailable)?.ok_or_else(||s3s::s3_error!(OperationAborted))?;
	let expected: serde_json::Value = row.get(0);
	if expected["size"] != facts.size
		|| expected["sha256"] != serde_json::json!(facts.sha256)
		|| expected["etag"] != facts.etag
		|| expected["properties"] != serde_json::to_value(&facts.properties).map_err(unavailable)?
	{
		return Err(s3s::s3_error!(OperationAborted));
	}
	if row.get::<_, String>(1) == "native_completed" {
		return if row.get::<_, Option<serde_json::Value>>(2).as_ref() == Some(&receipt) {
			Ok(())
		} else {
			Err(s3s::s3_error!(OperationAborted))
		};
	}
	let count=tx.execute("UPDATE mutation_attempt SET request_phase='native_completed',verification_state='completed_transport',native_result=$2,updated_at=clock_timestamp() WHERE id=$1 AND operation_id=$3 AND dispatch_token=$4 AND source_id=$5 AND request_phase='publish_dispatched'", &[&copy.attempt,&receipt,&lease.operation,&lease.dispatch_token,&copy.source]).await.map_err(unavailable)?;
	if count != 1 {
		return Err(s3s::s3_error!(OperationAborted));
	}
	tx.execute(
		"UPDATE hydra.native_response_receipt SET restored_generation=current_setting('hydra.projection_generation')::bigint WHERE attempt_id=$1 AND stage='put'",
		&[&copy.attempt],
	)
	.await
	.map_err(unavailable)?;
	super::multipart::state::commit_operation(service, tx, lease.operation).await
}
pub async fn commit_verified(service: &ObjectService, lease: &Lease, facts: &PayloadFacts, copy: &VerifiedReplica) -> s3s::S3Result<MutationReceipt> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	operations::lock_lease(&tx, lease).await.map_err(unavailable)?;
	let attempt=tx.query_one("SELECT config_generation,credential_generation,request_phase,expected_native_state FROM mutation_attempt WHERE id=$1 AND operation_id=$2 AND lease_token=$3 AND source_id=$4 FOR UPDATE", &[&copy.attempt,&lease.operation,&lease.token,&copy.source]).await.map_err(unavailable)?;
	if tx.query_opt("SELECT s.id FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id JOIN bucket_source b ON b.source_id=s.id WHERE s.id=$1 AND s.config_generation=$2 AND c.generation=$3 AND b.bucket_id=$4 AND b.applied_state='active' AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted FOR SHARE OF s,c,b", &[&copy.source,&copy.config_generation,&copy.credential_generation,&lease.bucket]).await.map_err(unavailable)?.is_none(){return Err(s3s::s3_error!(OperationAborted))}
	if attempt.get::<_, i64>(0) != copy.config_generation
		|| attempt.get::<_, i64>(1) != copy.credential_generation
		|| attempt.get::<_, String>(2) != "native_completed"
		|| attempt.get::<_, serde_json::Value>(3)["size"] != facts.size
		|| attempt.get::<_, serde_json::Value>(3)["sha256"] != serde_json::json!(facts.sha256)
		|| attempt.get::<_, serde_json::Value>(3)["etag"] != facts.etag
		|| attempt.get::<_, serde_json::Value>(3)["properties"] != serde_json::to_value(&facts.properties).map_err(unavailable)?
	{
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let row = tx
		.query_one(
			r#"SELECT COALESCE(f.parent_revision_ids,o.expected_parents),COALESCE(o.policy_context->>'effectiveVersioning',
			 CASE WHEN o.policy_context->>'versioningMode'='on' THEN 'enabled' ELSE 'never_enabled' END)
			 FROM operation o LEFT JOIN object_finalization f ON f.operation_id=o.id
			 WHERE o.id=$1 AND o.state='prepared' FOR UPDATE OF o"#,
			&[&lease.operation],
		)
		.await
		.map_err(unavailable)?;
	let parents: Vec<Uuid> = row.get(0);
	let mode: String = row.get(1);
	if mode == "enabled" && copy.native_version.as_deref().is_none_or(|v| v == "null" || v.is_empty())
		|| mode == "suspended" && copy.native_version.as_deref() != Some("null")
	{
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let revision = Uuid::new_v4();
	let logical_version = Uuid::new_v4();
	let logical_checksum = attempt.get::<_, serde_json::Value>(3).get("logicalChecksum").cloned().filter(|v| !v.is_null());
	let metadata = serde_json::to_value(&facts.properties).map_err(unavailable)?;
	let modified = tx
		.query_one(
			r#"INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,parent_revision_ids,logical_version_id,
		     kind,bytes_count,sha256,logical_etag,logical_last_modified,metadata,origin_site,policy_context,logical_order,logical_checksum)
		   SELECT $2,o.bucket_id,o.key_bytes,o.key_hash,$3,$4,'put',$5,$6,$7,clock_timestamp(),$8,o.origin_site,o.policy_context,
		     COALESCE((SELECT max(r.logical_order) FROM object_revision r WHERE r.bucket_id=o.bucket_id AND r.key_bytes=o.key_bytes),0)+1,$9
		   FROM operation o WHERE o.id=$1
		   RETURNING floor(extract(epoch FROM logical_last_modified))::bigint"#,
			&[
				&lease.operation,
				&revision,
				&parents,
				&logical_version,
				&facts.size,
				&facts.sha256,
				&facts.etag,
				&metadata,
				&logical_checksum,
			],
		)
		.await
		.map_err(unavailable)?
		.get::<_, i64>(0);
	let wire_version = crate::state::versions::register(&tx, revision).await.map_err(unavailable)?;
	if mode != "enabled" {
		tx.execute(
		"UPDATE replica_state SET state='stale' WHERE revision_id=ANY($1) AND (native_version_id IS NULL OR native_version_id='null') AND delete_outcome IS DISTINCT FROM 'absent'",
		&[&parents],
	)
	.await
	.map_err(unavailable)?;
	}
	tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,verified_size,verified_hash,state,last_verified) SELECT $1,$2,logical_version_id,$3,$4,$5,$6,'verified',clock_timestamp() FROM object_revision WHERE id=$1", &[&revision,&copy.source,&copy.native_version,&copy.native_etag,&facts.size,&facts.sha256]).await.map_err(unavailable)?;
	crate::state::aliases::record(&tx, revision, copy.source, copy.native_version.as_deref(), Some(&copy.native_etag))
		.await
		.map_err(unavailable)?;
	let destinations = tx
		.query(
			"SELECT source_id FROM bucket_source WHERE bucket_id=$1 AND desired_enabled AND applied_state IN ('active','initializing') AND source_id<>$2",
			&[&lease.bucket, &copy.source],
		)
		.await
		.map_err(unavailable)?;
	for destination in destinations {
		let target: Uuid = destination.get(0);
		tx.execute(
			"INSERT INTO replica_state(revision_id,source_id,logical_version_id,state) SELECT $1,$2,logical_version_id,'missing' FROM object_revision WHERE id=$1",
			&[&revision, &target],
		)
		.await
		.map_err(unavailable)?;
		tx.execute(
			"INSERT INTO repair_job(id,revision_id,destination_source_id,kind) VALUES($1,$2,$3,'repair') ON CONFLICT DO NOTHING",
			&[&Uuid::new_v4(), &revision, &target],
		)
		.await
		.map_err(unavailable)?;
	}
	tx.execute("INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state,catalog_generation) SELECT bucket_id,key_bytes,key_hash,$2,'live',1 FROM operation WHERE id=$1 ON CONFLICT(bucket_id,key_bytes) DO UPDATE SET head_revision_id=excluded.head_revision_id,state='live',catalog_generation=object_head.catalog_generation+1", &[&lease.operation,&revision]).await.map_err(unavailable)?;
	crate::state::aliases::head_changed(&tx, revision, lease.operation).await.map_err(unavailable)?;
	let native = serde_json::json!({"versionId":copy.native_version,"etag":copy.native_etag,"size":facts.size,"sha256":facts.sha256,"integrityEvidence":"validated_input_and_completed_transport","configGeneration":copy.config_generation,"credentialGeneration":copy.credential_generation});
	tx.execute("UPDATE mutation_attempt SET request_phase='completed',verification_state='verified',native_result=$2,updated_at=clock_timestamp() WHERE id=$1 AND operation_id=$3 AND lease_token=$4", &[&copy.attempt,&native,&lease.operation,&lease.token]).await.map_err(unavailable)?;
	tx.execute(
		"UPDATE operation SET state='committed',result_revision_id=$2,record_version=record_version+1,updated_at=clock_timestamp() WHERE id=$1",
		&[&lease.operation, &revision],
	)
	.await
	.map_err(unavailable)?;
	let payload = serde_json::to_vec(&serde_json::json!({"schemaVersion":1,"operationId":lease.operation,"revisionId":revision})).map_err(unavailable)?;
	crate::state::outbox::insert(
		&tx,
		&Event {
			id: Uuid::new_v4(),
			producer: lease.operation,
			kind: "ObjectCommitted",
			payload: &payload,
		},
	)
	.await
	.map_err(|error| {
		eprintln!(
			"{}",
			serde_json::json!({"event":"object_commit_journal_rejected","operationId":lease.operation,"reason":error.to_string()})
		);
		unavailable(error)
	})?;
	tx.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp(),phase='committed' WHERE operation_id=$1 AND token=$2",
		&[&lease.operation, &lease.token],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)?;
	Ok(MutationReceipt {
		operation: lease.operation,
		revision,
		version_id: wire_version,
		etag: facts.etag.clone(),
		modified: s3s::dto::Timestamp::from_unix_seconds(modified).map_err(unavailable)?,
	})
}
