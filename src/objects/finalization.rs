use super::{
	ObjectService,
	conditions::TargetConditions,
	model::{PayloadFacts, unavailable},
};
use crate::state::{body_leases, types::Lease};
use s3s::{
	S3Result,
	dto::{ETag, PutObjectInput},
};
use std::{collections::HashMap, time::Duration};
use uuid::Uuid;

pub struct Grant {
	pub lease: Lease,
	pub conditions: HashMap<Uuid, TargetConditions>,
}

pub async fn claim(
	service: &ObjectService,
	lease: &Lease,
	facts: &PayloadFacts,
	attempts: &[(Uuid, TargetConditions)],
	input: &PutObjectInput,
) -> S3Result<Grant> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	if !body_leases::lock(&tx, lease).await.map_err(unavailable)? {
		return Ok(Grant {
			lease: lease.clone(),
			conditions: attempts.iter().cloned().collect(),
		});
	}
	let evidence = serde_json::to_value(facts).map_err(unavailable)?;
	// Persist validated-body evidence without granting any native Complete.
	tx.execute(
		"UPDATE mutation_attempt SET expected_native_state=$2 WHERE operation_id=$1 AND worker_owner=$3 AND request_phase IN ('create_dispatched','staging')",
		&[&lease.operation, &evidence, &lease.owner],
	)
	.await
	.map_err(unavailable)?;
	tx.commit().await.map_err(unavailable)?;
	drop(db);
	let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
	loop {
		if let Some(grant) = claim_once(service, lease, attempts, input).await? {
			return Ok(grant);
		}
		if tokio::time::Instant::now() >= deadline {
			return Err(s3s::s3_error!(OperationAborted));
		}
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
}

async fn claim_once(service: &ObjectService, lease: &Lease, attempts: &[(Uuid, TargetConditions)], input: &PutObjectInput) -> S3Result<Option<Grant>> {
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	if !body_leases::lock(&tx, lease).await.map_err(unavailable)? {
		return Err(s3s::s3_error!(OperationAborted));
	}
	super::client_auth::check(&tx, lease.operation).await?;
	let valid: bool = tx
		.query_one(
			r#"SELECT EXISTS(SELECT 1 FROM operation o JOIN virtual_bucket v ON v.id=o.bucket_id
	 JOIN bucket_policy p ON p.bucket_id=v.id WHERE o.id=$1 AND o.state='prepared' AND p.versioning_mode='on'
	 AND p.effective_versioning='enabled' AND o.policy_context->>'bucketRevision'=v.desired_revision::text)"#,
			&[&lease.operation],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	if !valid {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let row = tx
		.query_opt(
			r#"INSERT INTO object_lease(bucket_id,key_bytes,key_hash,owner_instance,token,expires_at,operation_id)
	 SELECT bucket_id,key_bytes,key_hash,$2,1,clock_timestamp()+interval '60 seconds',id FROM operation WHERE id=$1
	 ON CONFLICT(bucket_id,key_bytes) DO UPDATE SET owner_instance=excluded.owner_instance,token=object_lease.token+1,
	 expires_at=excluded.expires_at,operation_id=excluded.operation_id,phase='finalization'
	 WHERE object_lease.expires_at<=clock_timestamp() RETURNING token"#,
			&[&lease.operation, &lease.owner],
		)
		.await
		.map_err(unavailable)?;
	let Some(row) = row else {
		return Ok(None);
	};
	let pending: bool = tx
		.query_one(
			r#"SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id
	 WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND o.id<>$3 AND (m.request_phase IN ('publish_armed','publish_dispatched','native_completed')
	 OR (m.completion_authorized AND m.request_phase IN ('create_dispatched','staging')))
	 AND NOT(o.kind='put' AND o.state IN ('committed','replicating','converged')
	 AND o.policy_context->>'effectiveVersioning'='enabled' AND EXISTS(
	 SELECT 1 FROM object_version v WHERE v.revision_id=o.result_revision_id AND v.removed_at IS NULL AND v.wire_version_id<>'null')))"#,
			&[&lease.bucket, &lease.key, &lease.operation],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	if pending {
		return Ok(None);
	}
	let head=tx.query_opt("SELECT h.head_revision_id,h.state,r.logical_etag FROM object_head h LEFT JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2",
		&[&lease.bucket,&lease.key]).await.map_err(unavailable)?;
	let existing = head.as_ref().filter(|r| r.get::<_, String>(1) != "deleted");
	let etag = existing
		.and_then(|r| r.get::<_, Option<String>>(2))
		.map(|s| ETag::parse_http_header(s.as_bytes()).map_err(unavailable))
		.transpose()?;
	let matches = input.if_match.as_ref().is_none_or(|c| etag.as_ref().is_some_and(|e| c.matches_strong(e)));
	let none = input.if_none_match.as_ref().is_none_or(|c| etag.as_ref().is_none_or(|e| !c.matches_weak(e)));
	if !matches || !none {
		return Err(s3s::s3_error!(PreconditionFailed));
	}
	if existing.is_some_and(|r| r.get::<_, String>(1) == "conflict") && (input.if_match.is_some() || input.if_none_match.is_some()) {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let parents = crate::state::operations::parents(&*tx, lease.bucket, &lease.key).await.map_err(unavailable)?;
	let conditional = input.if_match.is_some() || input.if_none_match.is_some();
	let mut conditions = HashMap::new();
	for (attempt, _) in attempts {
		let target = if !conditional {
			TargetConditions::default()
		} else if let Some(current) = existing {
			let native = tx
				.query_opt(
					r#"SELECT r.native_etag FROM replica_state r JOIN mutation_attempt m ON m.source_id=r.source_id
				 WHERE m.id=$1 AND r.revision_id=$2 AND r.state='verified' AND r.native_etag IS NOT NULL"#,
					&[&attempt, &current.get::<_, Option<Uuid>>(0)],
				)
				.await
				.map_err(unavailable)?;
			let Some(native) = native else {
				continue;
			};
			TargetConditions {
				if_match: Some(native.get(0)),
				if_none_match: None,
			}
		} else {
			TargetConditions {
				if_match: None,
				if_none_match: Some("*".to_owned()),
			}
		};
		conditions.insert(*attempt, target);
	}
	if conditions.is_empty() {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let token: i64 = row.get(0);
	tx.execute(
		"INSERT INTO object_finalization(operation_id,lease_token,parent_revision_ids) VALUES($1,$2,$3)",
		&[&lease.operation, &token, &parents],
	)
	.await
	.map_err(unavailable)?;
	tx.execute("UPDATE object_body_lease SET state='finalized' WHERE operation_id=$1", &[&lease.operation])
		.await
		.map_err(unavailable)?;
	tx.execute(
		"UPDATE mutation_attempt SET lease_token=$2 WHERE operation_id=$1 AND dispatch_token=$3",
		&[&lease.operation, &token, &lease.dispatch_token],
	)
	.await
	.map_err(unavailable)?;
	tx.commit().await.map_err(unavailable)?;
	Ok(Some(Grant {
		lease: Lease { token, ..lease.clone() },
		conditions,
	}))
}
