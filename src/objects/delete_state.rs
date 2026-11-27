use super::{ObjectService, model::unavailable};
use crate::state::types::Lease;
use s3s::S3Result;
use uuid::Uuid;

#[derive(Clone)]
pub struct Receipt {
	pub attempt: Uuid,
	pub source: Uuid,
	pub config: i64,
	pub credential: i64,
	pub version: Option<String>,
	pub marker: bool,
	pub absent: bool,
}
pub async fn completed(service: &ObjectService, lease: &Lease, copy: &Receipt) -> S3Result<()> {
	let receipt = serde_json::json!({"kind":"delete","versionId":copy.version,"deleteMarker":copy.marker,"knownAbsent":copy.absent});
	crate::state::native_receipts::record(&service.pools.foreground, copy.attempt, lease.operation, copy.source, "delete", &receipt)
		.await
		.map_err(unavailable)?;
	let db = service.pools.foreground.get().await.map_err(unavailable)?;
	let count=db.execute("UPDATE mutation_attempt SET request_phase='native_completed',verification_state=CASE WHEN expected_native_state->>'noNativeTarget'='true' THEN 'completed_local_absence' ELSE 'completed_transport' END,native_result=COALESCE(native_result,'{}')||$3,updated_at=clock_timestamp() WHERE id=$1 AND dispatch_token=$2 AND operation_id=$4 AND source_id=$5 AND config_generation=$6 AND credential_generation=$7 AND request_phase='publish_dispatched'", &[&copy.attempt,&lease.token,&receipt,&lease.operation,&copy.source,&copy.config,&copy.credential]).await.map_err(unavailable)?;
	if count != 1 {
		let known=db.query_opt("SELECT id FROM mutation_attempt WHERE id=$1 AND dispatch_token=$2 AND operation_id=$4 AND source_id=$5 AND config_generation=$6 AND credential_generation=$7 AND request_phase='native_completed' AND native_result=$3", &[&copy.attempt,&lease.token,&receipt,&lease.operation,&copy.source,&copy.config,&copy.credential]).await.map_err(unavailable)?;
		if known.is_none() {
			return Err(s3s::s3_error!(OperationAborted));
		}
	}
	Ok(())
}
pub async fn commit(service: &ObjectService, lease: &Lease, copy: &Receipt) -> S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	crate::state::operations::lock_lease(&tx, lease).await.map_err(unavailable)?;
	let valid:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN source_connection s ON s.id=m.source_id JOIN backend_credential c ON c.profile_id=s.credential_id JOIN bucket_source b ON b.source_id=s.id WHERE m.id=$1 AND m.operation_id=$2 AND m.lease_token=$3 AND m.request_phase='native_completed' AND s.id=$4 AND s.config_generation=$5 AND c.generation=$6 AND s.applied_config_generation=s.config_generation AND s.applied_credential_generation=c.generation AND NOT s.deleted AND NOT c.deleted AND b.bucket_id=$7 AND b.applied_state='active' AND b.desired_enabled)", &[&copy.attempt,&lease.operation,&lease.token,&copy.source,&copy.config,&copy.credential,&lease.bucket]).await.map_err(unavailable)?.get(0);
	if !valid {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let exact: bool = tx
		.query_one("SELECT kind='delete_version' FROM operation WHERE id=$1", &[&lease.operation])
		.await
		.map_err(unavailable)?
		.get(0);
	if exact {
		let revision = crate::state::version_deletion::commit(&tx, lease, copy.source, copy.attempt, service.site)
			.await
			.map_err(unavailable)?;
		event(&tx, lease.operation, revision, copy.source, "VersionDeleted", lease.operation).await?;
		return crate::state::commit(tx).await.map_err(unavailable);
	}
	let row = tx
		.query_one(
			"SELECT expected_parents,policy_context->>'effectiveVersioning' FROM operation WHERE id=$1 AND state='prepared' FOR UPDATE",
			&[&lease.operation],
		)
		.await
		.map_err(unavailable)?;
	let parents: Vec<Uuid> = row.get(0);
	let mode = row.get::<_, Option<String>>(1);
	if mode.as_deref().is_some_and(|m| matches!(m, "enabled" | "suspended")) && !copy.marker && !copy.absent {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let revision = Uuid::new_v4();
	tx.execute(
		r#"INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,parent_revision_ids,logical_version_id,
	 kind,logical_last_modified,origin_site,policy_context,logical_order)
	 SELECT $2,o.bucket_id,o.key_bytes,o.key_hash,$3,$4,'delete',clock_timestamp(),o.origin_site,o.policy_context,
	 COALESCE((SELECT max(r.logical_order) FROM object_revision r WHERE r.bucket_id=o.bucket_id AND r.key_bytes=o.key_bytes),0)+1
	 FROM operation o WHERE o.id=$1"#,
		&[&lease.operation, &revision, &parents, &Uuid::new_v4()],
	)
	.await
	.map_err(unavailable)?;
	crate::state::versions::register(&tx, revision).await.map_err(unavailable)?;
	tx.execute("INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state,catalog_generation) SELECT bucket_id,key_bytes,key_hash,$2,'deleted',1 FROM operation WHERE id=$1 ON CONFLICT(bucket_id,key_bytes) DO UPDATE SET head_revision_id=excluded.head_revision_id,state='deleted',catalog_generation=object_head.catalog_generation+1", &[&lease.operation,&revision]).await.map_err(unavailable)?;
	let sources: Vec<Uuid> = tx
		.query(
			"SELECT source_id FROM bucket_source WHERE bucket_id=$1 AND desired_enabled AND applied_state IN ('active','initializing')",
			&[&lease.bucket],
		)
		.await
		.map_err(unavailable)?
		.iter()
		.map(|r| r.get(0))
		.collect();
	tx.execute(
		"INSERT INTO delete_record(delete_revision,bucket_id,key_bytes,causal_frontier,required_sources,required_sites) VALUES($1,$2,$3,$4,$5,$6)",
		&[&revision, &lease.bucket, &lease.key, &parents, &sources, &vec![service.site]],
	)
	.await
	.map_err(unavailable)?;
	if mode.as_deref() != Some("enabled") {
		tx.execute(
		"UPDATE replica_state SET state='stale' WHERE revision_id=ANY($1) AND (native_version_id IS NULL OR native_version_id='null') AND delete_outcome IS DISTINCT FROM 'absent'",
		&[&parents],
	)
	.await
	.map_err(unavailable)?;
	}
	for source in sources {
		let state = if source == copy.source { "verified" } else { "missing" };
		tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,state,last_verified) SELECT id,$2,logical_version_id,$3,$4,CASE WHEN $4='verified' THEN clock_timestamp() ELSE NULL END FROM object_revision WHERE id=$1", &[&revision,&source,&if source==copy.source{copy.version.clone()}else{None},&state]).await.map_err(unavailable)?;
		if source != copy.source {
			tx.execute(
				"INSERT INTO repair_job(id,revision_id,destination_source_id,kind) VALUES($1,$2,$3,'delete') ON CONFLICT DO NOTHING",
				&[&Uuid::new_v4(), &revision, &source],
			)
			.await
			.map_err(unavailable)?;
		}
	}
	tx.execute(
		"UPDATE replica_state SET delete_outcome=$3 WHERE revision_id=$1 AND source_id=$2",
		&[
			&revision,
			&copy.source,
			&if copy.absent {
				Some("absent")
			} else if copy.marker {
				Some("marker")
			} else {
				None
			},
		],
	)
	.await
	.map_err(unavailable)?;
	crate::state::aliases::record(&tx, revision, copy.source, copy.version.as_deref(), None)
		.await
		.map_err(unavailable)?;
	tx.execute(
		"UPDATE mutation_attempt SET request_phase='completed',verification_state='verified',updated_at=clock_timestamp() WHERE id=$1",
		&[&copy.attempt],
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE operation SET state='committed',result_revision_id=$2,record_version=record_version+1,updated_at=clock_timestamp() WHERE id=$1",
		&[&lease.operation, &revision],
	)
	.await
	.map_err(unavailable)?;
	event(&tx, lease.operation, revision, copy.source, "ObjectDeleted", lease.operation).await?;
	tx.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp(),phase='committed' WHERE operation_id=$1 AND token=$2",
		&[&lease.operation, &lease.token],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}

pub async fn ready(service: &ObjectService, operation: Uuid) -> S3Result<()> {
	let rows = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query(
			"SELECT id FROM mutation_attempt WHERE operation_id=$1 AND request_phase='native_completed'",
			&[&operation],
		)
		.await
		.map_err(unavailable)?;
	for row in rows {
		let attempt = row.get(0);
		if super::delete_confirmation::recover(service, operation, attempt).await.is_ok() {
			attach(service, operation, attempt).await?;
		}
	}
	Ok(())
}
async fn attach(service: &ObjectService, operation: Uuid, attempt: Uuid) -> S3Result<()> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	tx.query_opt(
		"SELECT l.token FROM object_lease l JOIN operation o ON o.bucket_id=l.bucket_id AND o.key_bytes=l.key_bytes WHERE o.id=$1 FOR UPDATE OF l",
		&[&operation],
	)
	.await
	.map_err(unavailable)?;
	let Some(row)=tx.query_opt("SELECT o.result_revision_id,m.source_id,m.native_result,m.config_generation,m.credential_generation,o.kind,m.expected_native_state FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.id=$1 AND m.id=$2 AND m.request_phase='native_completed' FOR UPDATE OF o,m", &[&operation,&attempt]).await.map_err(unavailable)? else{return Ok(());};
	let Some(revision) = row.get::<_, Option<Uuid>>(0) else {
		return Ok(());
	};
	let source: Uuid = row.get(1);
	let receipt: serde_json::Value = row.get(2);
	if receipt["kind"] != "delete" {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let exact = row.get::<_, String>(5) == "delete_version" && row.get::<_, serde_json::Value>(6)["selectionOnly"] != true;
	if !exact && receipt["deleteMarker"] != true && receipt["knownAbsent"] != true {
		let mode: Option<String> = tx
			.query_one("SELECT policy_context->>'effectiveVersioning' FROM operation WHERE id=$1", &[&operation])
			.await
			.map_err(unavailable)?
			.get(0);
		if matches!(mode.as_deref(), Some("enabled" | "suspended")) {
			return Ok(());
		}
	}
	let head: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM object_head WHERE head_revision_id=$1 AND state='deleted')",
			&[&revision],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	let current:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id WHERE s.id=$1 AND s.config_generation=$2 AND c.generation=$3 AND NOT s.deleted AND NOT c.deleted AND ($5 OR $6 OR EXISTS(SELECT 1 FROM object_version v WHERE v.revision_id=$4 AND v.removed_at IS NULL)))", &[&source,&row.get::<_,i64>(3),&row.get::<_,i64>(4),&revision,&exact,&head]).await.map_err(unavailable)?.get(0);
	let state = if current { "verified" } else { "indeterminate" };
	let version = receipt["versionId"].as_str().map(str::to_owned);
	tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,state,last_verified) SELECT id,$2,logical_version_id,$3,$4,clock_timestamp() FROM object_revision WHERE id=$1 ON CONFLICT(revision_id,source_id) DO UPDATE SET native_version_id=excluded.native_version_id,state=excluded.state,last_verified=excluded.last_verified", &[&revision,&source,&version,&state]).await.map_err(unavailable)?;
	let outcome = if receipt["knownAbsent"] == true {
		Some("absent")
	} else if receipt["deleteMarker"] == true {
		Some("marker")
	} else {
		None
	};
	tx.execute(
		"UPDATE replica_state SET delete_outcome=$3 WHERE revision_id=$1 AND source_id=$2",
		&[&revision, &source, &outcome],
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE mutation_attempt SET request_phase='completed',verification_state=$2,updated_at=clock_timestamp() WHERE id=$1",
		&[&attempt, &state],
	)
	.await
	.map_err(unavailable)?;
	if current {
		if !exact {
			crate::state::aliases::record(&tx, revision, source, version.as_deref(), None)
				.await
				.map_err(unavailable)?;
			if !head {
				crate::state::aliases::reselect(&tx, revision, source).await.map_err(unavailable)?;
			}
		}
		crate::state::jobs::receipt(&tx, attempt, revision, source, if exact { "delete_version" } else { "delete" })
			.await
			.map_err(unavailable)?;
	}
	tx.execute("UPDATE operation o SET state='converged',record_version=record_version+1 WHERE o.id=$1 AND NOT EXISTS(SELECT 1 FROM delete_record d CROSS JOIN unnest(d.required_sources) source WHERE d.delete_revision=o.result_revision_id AND NOT EXISTS(SELECT 1 FROM replica_state r WHERE r.revision_id=o.result_revision_id AND r.source_id=source AND r.state='verified')) AND NOT EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=o.id AND m.request_phase IN ('publish_armed','publish_dispatched','native_completed'))", &[&operation]).await.map_err(unavailable)?;
	event(&tx, operation, revision, source, "ReplicaStateChanged", attempt).await?;
	crate::state::commit(tx).await.map_err(unavailable)
}
async fn event(tx: &deadpool_postgres::Transaction<'_>, operation: Uuid, revision: Uuid, source: Uuid, kind: &str, producer: Uuid) -> S3Result<()> {
	let payload =
		serde_json::to_vec(&serde_json::json!({"schemaVersion":1,"operationId":operation,"revisionId":revision,"sourceId":source})).map_err(unavailable)?;
	crate::state::outbox::insert(
		tx,
		&crate::state::types::Event {
			id: Uuid::new_v4(),
			producer,
			kind,
			payload: &payload,
		},
	)
	.await
	.map_err(unavailable)
}

pub async fn restore(service: std::sync::Arc<ObjectService>, prepared: &super::repair_state::Prepared) -> S3Result<()> {
	if prepared.kind == "delete" {
		let history: bool = service
			.pools
			.background
			.get()
			.await
			.map_err(unavailable)?
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM object_version WHERE revision_id=$1 AND removed_at IS NULL AND wire_version_id<>'null')",
				&[&prepared.revision],
			)
			.await
			.map_err(unavailable)?
			.get(0);
		if (history || !prepared.current) && super::version_mode::resolve(&service, prepared.lease.bucket).await? != super::version_mode::Mode::Enabled {
			return Err(s3s::s3_error!(NotImplemented, "history_requires_enabled"));
		}
	}
	let source = service
		.registry
		.sources(&service, prepared.lease.bucket)
		.await?
		.into_iter()
		.find(|s| s.id == prepared.destination)
		.ok_or_else(|| s3s::s3_error!(OperationAborted))?;
	super::repair_permissions::ensure_delete(&service, prepared.lease.operation, &source, prepared.kind == "delete_version").await?;
	let attempt = super::state::attempt_scoped(&service, &prepared.lease, &source, prepared.observation_scope, Some(&prepared.job)).await?;
	if prepared.selection {
		service
			.pools
			.foreground
			.get()
			.await
			.map_err(unavailable)?
			.execute(
				"UPDATE mutation_attempt SET expected_native_state='{\"selectionOnly\":true}'::jsonb WHERE id=$1 AND request_phase='prepared'",
				&[&attempt],
			)
			.await
			.map_err(unavailable)?;
	}
	if prepared.kind == "delete_version" {
		let target: String = service
			.pools
			.foreground
			.get()
			.await
			.map_err(unavailable)?
			.query_one(
				"SELECT policy_context->>'targetRevision' FROM operation WHERE id=$1",
				&[&prepared.lease.operation],
			)
			.await
			.map_err(unavailable)?
			.get(0);
		super::version_targets::prepare(&service, attempt, target.parse().map_err(unavailable)?, source.id).await?;
	}
	super::state::phase(&service, attempt, "publish_armed", None).await?;
	super::delete_fanout::publish(&service, &prepared.lease, &source, attempt, None).await?;
	ready(&service, prepared.lease.operation).await
}
