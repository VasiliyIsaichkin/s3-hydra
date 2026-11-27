use super::{
	ObjectService,
	conditions::TargetConditions,
	model::{PayloadFacts, unavailable},
};
use crate::state::{operations, types::Lease};
use std::{collections::HashMap, sync::Arc};
use uuid::Uuid;

pub struct Authorization {
	pub lease: Lease,
	pub conditions: HashMap<Uuid, TargetConditions>,
}
pub struct Completion {
	pub lease: Lease,
	pub conditions: TargetConditions,
	pub facts: Arc<PayloadFacts>,
}

pub async fn authorize(
	service: &ObjectService,
	lease: &Lease,
	facts: &PayloadFacts,
	attempts: &[(Uuid, TargetConditions)],
	input: &s3s::dto::PutObjectInput,
	staged: bool,
) -> s3s::S3Result<Authorization> {
	let grant = if staged {
		super::finalization::claim(service, lease, facts, attempts, input).await?
	} else {
		super::finalization::Grant {
			lease: lease.clone(),
			conditions: attempts.iter().cloned().collect(),
		}
	};
	let lease = &grant.lease;
	for feature in ["if_match", "if_none_match"] {
		let needed = grant.conditions.values().any(|c| {
			if feature == "if_match" {
				c.if_match.is_some()
			} else {
				c.if_none_match.is_some()
			}
		});
		if needed
			&& let Err(error) = super::capabilities::require(service, lease.bucket, feature, "CompleteMultipartUpload", "functional_positive_negative").await
		{
			let _ = super::state::failed(service, lease).await;
			return Err(error);
		}
	}
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	operations::lock_lease(&tx, lease).await.map_err(unavailable)?;
	super::client_auth::check(&tx, lease.operation).await?;
	let mut authorized = HashMap::new();
	for (id, conditions) in &grant.conditions {
		let evidence =
			serde_json::json!({"size":facts.size,"sha256":facts.sha256,"etag":facts.etag,"properties":facts.properties,"targetConditions":conditions});
		if tx.execute("UPDATE mutation_attempt SET expected_native_state=$4,completion_authorized=true,worker_lease_until=clock_timestamp()+interval '60 seconds',updated_at=clock_timestamp() WHERE id=$1 AND operation_id=$2 AND dispatch_token=$3 AND worker_owner=$5 AND lease_token=$6 AND worker_lease_until>clock_timestamp() AND request_phase IN ('create_dispatched','staging')", &[&id,&lease.operation,&lease.dispatch_token,&evidence,&lease.owner,&lease.token]).await.map_err(unavailable)?==1 {authorized.insert(*id,conditions.clone());}
	}
	crate::state::commit(tx).await.map_err(unavailable)?;
	Ok(Authorization {
		lease: grant.lease,
		conditions: authorized,
	})
}

pub async fn created(service: &ObjectService, lease: &Lease, id: Uuid, upload: &str) -> s3s::S3Result<bool> {
	let row=service.pools.foreground.get().await.map_err(unavailable)?.query_opt("UPDATE mutation_attempt SET native_upload_id=$3,request_phase=CASE WHEN request_phase='create_dispatched' AND worker_owner=$4 AND worker_lease_until>clock_timestamp() THEN 'staging' ELSE request_phase END,updated_at=clock_timestamp() WHERE id=$1 AND dispatch_token=$2 AND (native_upload_id IS NULL OR native_upload_id=$3) AND request_phase IN ('create_dispatched','abort_dispatched') RETURNING request_phase='staging'", &[&id,&lease.dispatch_token,&upload,&lease.owner]).await.map_err(unavailable)?;
	Ok(row.is_some_and(|row| row.get(0)))
}

pub async fn begin_abort(service: &ObjectService, id: Uuid, token: i64) -> s3s::S3Result<bool> {
	let count=service.pools.foreground.get().await.map_err(unavailable)?.execute("UPDATE mutation_attempt SET completion_authorized=false,request_phase='abort_dispatched',updated_at=clock_timestamp() WHERE id=$1 AND dispatch_token=$2 AND (request_phase IN ('prepared','create_dispatched','staging','publish_armed','abort_dispatched') OR (request_phase='rejected' AND native_upload_id IS NOT NULL))", &[&id,&token]).await.map_err(unavailable)?;
	Ok(count == 1)
}
pub async fn aborted(service: &ObjectService, id: Uuid, token: i64) -> s3s::S3Result<()> {
	service.pools.foreground.get().await.map_err(unavailable)?.execute("UPDATE mutation_attempt SET request_phase='aborted',verification_state='terminal_error',updated_at=clock_timestamp() WHERE id=$1 AND dispatch_token=$2 AND request_phase='abort_dispatched'", &[&id,&token]).await.map_err(unavailable)?;
	Ok(())
}
pub struct Pulse(tokio::task::JoinHandle<()>);
impl Drop for Pulse {
	fn drop(&mut self) {
		self.0.abort();
	}
}
pub fn pulse(service: Arc<ObjectService>, lease: Lease, id: Uuid) -> Pulse {
	Pulse(tokio::spawn(async move {
		loop {
			tokio::time::sleep(std::time::Duration::from_secs(20)).await;
			let Ok(db) = service.pools.foreground.get().await else {
				break;
			};
			let result=db.execute("UPDATE mutation_attempt SET worker_lease_until=clock_timestamp()+interval '60 seconds' WHERE id=$1 AND dispatch_token=$2 AND worker_owner=$3 AND worker_lease_until>clock_timestamp() AND request_phase IN ('create_dispatched','staging','publish_dispatched')", &[&id,&lease.dispatch_token,&lease.owner]).await;
			if !matches!(result, Ok(1)) {
				break;
			}
		}
	}))
}
