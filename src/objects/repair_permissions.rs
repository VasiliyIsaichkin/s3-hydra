use super::{ObjectService, model::unavailable, registry::Source};
use s3s::S3Result;

pub async fn refresh(db: &tokio_postgres::Client) -> S3Result<()> {
	// Mode changes are explicit. Neither a retry timer nor one recovered source
	// is sufficient to materialize immutable history in a mutable null slot.
	db.execute(
		r#"WITH recovered AS (
	 SELECT j.id FROM repair_job j JOIN object_revision r ON r.id=j.revision_id
	 JOIN bucket_policy p ON p.bucket_id=r.bucket_id
	 WHERE j.state='blocked' AND j.blocked_reason='history_requires_enabled' AND p.versioning_mode='on'
	 AND EXISTS(SELECT 1 FROM bucket_source b WHERE b.bucket_id=r.bucket_id AND b.desired_enabled)
	 AND NOT EXISTS(SELECT 1 FROM bucket_source b JOIN source_connection s ON s.id=b.source_id
	 JOIN backend_credential c ON c.profile_id=s.credential_id
	 WHERE b.bucket_id=r.bucket_id AND b.desired_enabled AND (b.applied_state<>'active' OR s.deleted OR c.deleted
	 OR s.applied_config_generation IS DISTINCT FROM s.config_generation
	 OR s.applied_credential_generation IS DISTINCT FROM c.generation OR NOT EXISTS(
	 SELECT 1 FROM capability_evidence e WHERE e.source_id=s.id AND e.config_generation=s.config_generation
	 AND e.credential_generation=c.generation AND e.operation='GetBucketVersioning' AND e.feature='native_enabled'
	 AND e.evidence_level='configuration_read' AND e.state='supported' AND e.verified_at>j.blocked_at)))
	 ORDER BY j.id LIMIT 32 FOR UPDATE OF j SKIP LOCKED
	 ) UPDATE repair_job j SET state='ready',next_attempt_at=clock_timestamp(),blocked_reason=NULL,blocked_at=NULL,blocked_context=NULL
	 FROM recovered r WHERE j.id=r.id"#,
		&[],
	)
	.await
	.map_err(unavailable)?;
	// A known successor makes the old obligation obsolete; age never does.
	db.execute(
		r#"WITH obsolete AS (
		     SELECT j.id FROM repair_job j
		     JOIN object_revision r ON r.id=j.revision_id
		     JOIN object_head h ON h.bucket_id=r.bucket_id AND h.key_bytes=r.key_bytes
		     WHERE j.state='blocked' AND j.kind<>'delete_version' AND h.head_revision_id<>j.revision_id
		       AND (j.kind='select_current' OR NOT EXISTS(SELECT 1 FROM object_version v WHERE v.revision_id=j.revision_id AND v.removed_at IS NULL))
		     ORDER BY j.id LIMIT 32 FOR UPDATE OF j SKIP LOCKED
		   ) UPDATE repair_job j
		   SET state='complete',blocked_reason='superseded',blocked_at=NULL,blocked_context=NULL,
		       lease_owner=NULL,lease_until=NULL
		   FROM obsolete o WHERE j.id=o.id"#,
		&[],
	)
	.await
	.map_err(unavailable)?;

	// A terminal denial received after first-copy ACK is still authoritative.
	// Bound each pass; unrelated destinations and obsolete revisions remain free.
	db.execute(
		r#"WITH denied AS (
		     SELECT j.id,m.updated_at,needed.operation,needed.feature,needed.level,m.native_result->>'error' AS error
		     FROM repair_job j JOIN operation o ON o.result_revision_id=j.revision_id
		     JOIN object_revision r ON r.id=j.revision_id
		     JOIN source_connection s ON s.id=j.destination_source_id
		     JOIN backend_credential c ON c.profile_id=s.credential_id
		     JOIN LATERAL (
		       SELECT request_phase,native_result,updated_at,config_generation,credential_generation
		       FROM mutation_attempt WHERE operation_id=o.id AND source_id=s.id
		       ORDER BY attempt DESC LIMIT 1
		     ) m ON true
		     CROSS JOIN LATERAL (SELECT
		       CASE WHEN j.kind='delete_version' THEN 'Versioning' WHEN r.kind='delete' THEN 'DeleteObject' ELSE 'PutGetHead' END AS operation,
		       CASE WHEN j.kind='delete_version' THEN 'exact_delete' ELSE 'basic' END AS feature,
		       CASE WHEN j.kind='delete_version' THEN 'functional_positive_negative' ELSE 'functional_positive' END AS level) needed
		     WHERE j.state='ready' AND j.kind IN ('repair','delete','delete_version','select_current') AND m.request_phase='rejected'
		       AND m.native_result->>'error' IN ('AccessDenied','InvalidAccessKeyId','SignatureDoesNotMatch','ObjectProtected')
		       AND m.config_generation=s.config_generation AND m.credential_generation=c.generation
		       AND NOT EXISTS (
		         SELECT 1 FROM capability_evidence e WHERE e.source_id=s.id
		           AND e.config_generation=s.config_generation AND e.credential_generation=c.generation
		           AND e.operation=needed.operation AND e.feature=needed.feature
		           AND e.evidence_level=needed.level AND e.state='supported'
		           AND e.verified_at>m.updated_at
		       )
		     ORDER BY j.next_attempt_at,j.id LIMIT 32 FOR UPDATE OF j SKIP LOCKED
		   ) UPDATE repair_job j
		   SET state='blocked',blocked_reason=CASE WHEN d.error='ObjectProtected' THEN 'protection' ELSE 'permissions' END,blocked_at=d.updated_at,
		       blocked_context=jsonb_build_object('operation',d.operation,'feature',d.feature,'level',d.level),
		       lease_owner=NULL,lease_until=NULL
		   FROM denied d WHERE j.id=d.id"#,
		&[],
	)
	.await
	.map_err(unavailable)?;

	// A retry timer is not evidence of restored permissions. Require a newer
	// functional control for this endpoint and its current credentials.
	db.execute(
		r#"WITH recovered AS (
		     SELECT j.id FROM repair_job j
		     JOIN source_connection s ON s.id=j.destination_source_id
		     JOIN backend_credential c ON c.profile_id=s.credential_id
		     WHERE j.state='blocked' AND j.blocked_reason IN ('permissions','protection')
		       AND NOT s.deleted AND NOT c.deleted AND EXISTS (
		         SELECT 1 FROM capability_evidence e
		         WHERE e.source_id=s.id AND e.config_generation=s.config_generation
		           AND e.credential_generation=c.generation AND e.state='supported'
		           AND e.operation=j.blocked_context->>'operation'
		           AND e.feature=j.blocked_context->>'feature'
		           AND e.evidence_level=j.blocked_context->>'level'
		           AND e.verified_at>j.blocked_at
		       )
		     ORDER BY j.blocked_at,j.id LIMIT 32 FOR UPDATE OF j SKIP LOCKED
		   ) UPDATE repair_job j
		   SET state='ready',blocked_reason=NULL,blocked_context=NULL,blocked_at=NULL,
		       next_attempt_at=clock_timestamp()
		   FROM recovered r WHERE j.id=r.id"#,
		&[],
	)
	.await
	.map_err(unavailable)?;
	Ok(())
}

pub async fn ensure(service: &ObjectService, operation: uuid::Uuid, source: &Source) -> S3Result<()> {
	ensure_form(service, operation, source, "PutGetHead", "basic", "functional_positive").await
}

pub async fn ensure_delete(service: &ObjectService, operation: uuid::Uuid, source: &Source, exact: bool) -> S3Result<()> {
	let result = if exact {
		ensure_form(service, operation, source, "Versioning", "exact_delete", "functional_positive_negative").await
	} else {
		ensure_form(service, operation, source, "DeleteObject", "basic", "functional_positive").await
	};
	result.map_err(|mut error| {
		error.set_message(if exact { "permissions_exact_delete" } else { "permissions_delete" });
		error
	})
}

async fn ensure_form(service: &ObjectService, operation: uuid::Uuid, source: &Source, native_operation: &str, feature: &str, level: &str) -> S3Result<()> {
	// Claim-time refresh can precede a foreground terminal response. Recheck
	// under the per-Key ownership acquired by prepare, before starting a new call.
	let denied: bool = service
		.pools
		.background
		.get()
		.await
		.map_err(unavailable)?
		.query_one(
			r#"SELECT EXISTS (
		     SELECT 1 FROM (
		       SELECT request_phase,native_result,updated_at,config_generation,credential_generation
		       FROM mutation_attempt WHERE operation_id=$1 AND source_id=$2
		       ORDER BY attempt DESC LIMIT 1
		     ) m WHERE m.request_phase='rejected'
		       AND m.native_result->>'error' IN ('AccessDenied','InvalidAccessKeyId','SignatureDoesNotMatch','ObjectProtected')
		       AND m.config_generation=$3 AND m.credential_generation=$4
		       AND NOT EXISTS (
		         SELECT 1 FROM capability_evidence e WHERE e.source_id=$2
		           AND e.config_generation=$3 AND e.credential_generation=$4
		           AND e.operation=$5 AND e.feature=$6
		           AND e.evidence_level=$7 AND e.state='supported'
		           AND e.verified_at>m.updated_at
		       )
		   )"#,
			&[&operation, &source.id, &source.config, &source.credential, &native_operation, &feature, &level],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	if denied {
		return Err(s3s::s3_error!(AccessDenied));
	}
	Ok(())
}
