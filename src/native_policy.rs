mod state;
mod versions;
use crate::{
	objects::{ObjectService, model::unavailable},
	sources::{self, policies},
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::sync::{Notify, watch};

pub async fn serve(service: Arc<ObjectService>, wake: Arc<Notify>, mut stopping: watch::Receiver<bool>) {
	loop {
		if *stopping.borrow() {
			break;
		}
		let result = tokio::select! {_=stopping.changed()=>break,result=pending(&service)=>result};
		if matches!(result, Ok(true)) {
			continue;
		}
		if result.is_err() {
			eprintln!("native_policy_pending");
		}
		let delay = state::delay(&service).await.unwrap_or(service.observation.queue_poll_interval);
		tokio::select! {_=stopping.changed()=>break,_=wake.notified()=>{},_=tokio::time::sleep(delay)=>{}}
	}
}

async fn pending(service: &Arc<ObjectService>) -> s3s::S3Result<bool> {
	if !service.management.recovery.permits_native_background() {
		return Ok(false);
	}
	let Some(_admission) = service.management.lifecycle.admit() else {
		return Ok(false);
	};
	let Some(job) = state::claim(service).await? else {
		return Ok(false);
	};
	let renewal = service.clone();
	let (bucket, source, token) = (job.bucket, job.source, job.token);
	struct Renewal(tokio::task::JoinHandle<()>);
	impl Drop for Renewal {
		fn drop(&mut self) {
			self.0.abort();
		}
	}
	let _renewal = Renewal(tokio::spawn(async move {
		loop {
			tokio::time::sleep(Duration::from_secs(20)).await;
			let Ok(db) = renewal.pools.background.get().await else {
				break;
			};
			if !matches!(db.execute("UPDATE native_policy_application SET lease_until=clock_timestamp()+interval '60 seconds' WHERE bucket_id=$1 AND source_id=$2 AND lease_owner=$3 AND lease_token=$4 AND lease_until>clock_timestamp()", &[&bucket,&source,&renewal.instance,&token]).await,Ok(1)) {break;}
		}
	}));
	let result = apply(service, &job).await;
	if result.is_err() {
		state::finish(service, &job, "pending", None, Some("NativePolicyReadUnavailable")).await?;
	}
	let _ = crate::objects::version_mode::resolve(service, job.bucket).await;
	println!(
		"{}",
		json!({"event":"native_policy_job_finished","bucketId":job.bucket,"sourceId":job.source,"revision":job.revision,"leaseToken":job.token})
	);
	Ok(true)
}

async fn apply(service: &ObjectService, job: &state::Job) -> s3s::S3Result<()> {
	let (native, projection) = client(service, job).await?;
	let mut actual = json!({"nativeSettings":{}});
	let mut desired = vec![("versioningMode", job.desired["versioningMode"].clone())];
	for (field, value) in job.desired["nativeSettings"].as_object().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))? {
		desired.push((field.as_str(), value.clone()));
	}
	let mut blocked: Option<String> = None;
	let mut retryable: Option<String> = None;
	for (field, value) in desired {
		let current = bounded(policies::read(&native, field)).await;
		if let Ok(current) = &current {
			if field == "versioningMode" {
				actual[field] = current.clone();
			} else {
				actual["nativeSettings"][field] = current.clone();
			}
		}
		if state::unresolved(service, job, field).await? {
			blocked = Some("NativePolicyOutcomeUnknown".to_owned());
			continue;
		}
		let current = match current {
			Ok(v) => v,
			Err(e) => {
				let reason = format!("NativePolicyRead:{}", e.code);
				if e.state == "unknown" {
					retryable = Some(reason);
				} else {
					blocked.get_or_insert(reason);
				}
				continue;
			}
		};
		if current == value {
			if field == "versioningMode" && versions::needs_refresh(service, job, &value).await? {
				versions::refresh(service, job, &native).await?;
			}
			continue;
		}
		if field == "objectLock" && !policies::protection_allows(&current, &value) {
			blocked.get_or_insert("NativeProtectionWeakeningBlocked".into());
			continue;
		}
		let attempt = state::dispatch(service, job, field, &value, projection).await?;
		let result = bounded(policies::write(&native, field, &value)).await;
		let outcome = match &result {
			Ok(()) => "succeeded",
			Err(e) if e.code == "SourceDispatchDeferred" => "rejected",
			Err(e)
				if e.state == "forbidden"
					|| e.state == "unsupported"
					|| matches!(
						e.code.as_str(),
						"InvalidArgument" | "InvalidRequest" | "MalformedXML" | "InvalidBucketState" | "InvalidTag" | "InvalidRetentionPeriod"
					) =>
			{
				"rejected"
			}
			Err(_) => "unknown",
		};
		state::receipt(service, attempt, outcome, result.as_ref().err().map(|e| e.code.as_str())).await?;
		if let Err(error) = &result {
			state::evidence(service, job, field, &value, error.state).await?;
		}
		if let Err(e) = result {
			if outcome == "unknown" {
				blocked = Some("NativePolicyOutcomeUnknown".into());
			} else {
				blocked.get_or_insert(format!("NativePolicyWrite:{}", e.code));
			}
			continue;
		}
		let readback = bounded(policies::read(&native, field)).await;
		match readback {
			Ok(ref read) if *read == value => {
				state::evidence(service, job, field, &value, "supported").await?;
				if field == "versioningMode" {
					versions::refresh(service, job, &native).await?;
					actual[field] = read.clone();
				} else {
					actual["nativeSettings"][field] = read.clone();
				}
			}
			Ok(read) => {
				state::evidence(service, job, field, &value, "unsupported").await?;
				if field == "versioningMode" {
					actual[field] = read;
				} else {
					actual["nativeSettings"][field] = read;
				}
				blocked.get_or_insert("NativePolicyReadbackMismatch".into());
			}
			Err(e) => {
				if e.state == "unknown" {
					retryable = Some("NativePolicyReadbackUnavailable".into());
				} else {
					blocked.get_or_insert(format!("NativePolicyReadback:{}", e.code));
				}
			}
		}
	}
	state::finish(
		service,
		job,
		if blocked.is_some() {
			"blocked"
		} else if retryable.is_some() {
			"pending"
		} else {
			"applied"
		},
		Some(&actual),
		blocked.as_deref().or(retryable.as_deref()),
	)
	.await
}

async fn bounded<T>(future: impl std::future::Future<Output = sources::Result<T>>) -> sources::Result<T> {
	tokio::time::timeout(Duration::from_secs(5), future)
		.await
		.map_err(|_| sources::Error::local("NativePolicyTimeout"))?
}

async fn client(service: &ObjectService, job: &state::Job) -> s3s::S3Result<(sources::Native, i64)> {
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let projection = db.projection_generation().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let row=tx.query_opt("SELECT s.endpoint,s.bucket_name,s.region,s.addressing_style,s.credential_id FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id JOIN key_material k ON k.id=c.key_material_id WHERE s.id=$1 AND s.config_generation=$2 AND c.generation=$3 AND s.applied_config_generation=s.config_generation AND s.applied_credential_generation=c.generation AND NOT s.deleted AND NOT c.deleted AND NOT k.deleted AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at>clock_timestamp()) FOR SHARE OF s,c,k",&[&job.source,&job.config,&job.credential]).await.map_err(unavailable)?.ok_or_else(||s3s::s3_error!(ServiceUnavailable))?;
	let pair = crate::management::keys::reveal(&service.management, &tx, "credentials", row.get(4))
		.await
		.map_err(unavailable)?;
	let descriptor = sources::Descriptor {
		endpoint: row.get(0),
		bucket: row.get(1),
		region: row.get(2),
		path_style: row.get::<_, String>(3) == "path",
	};
	let origin = descriptor.tls_origin().ok_or_else(|| unavailable("InvalidEndpoint"))?;
	let ca = service
		.management
		.source_trust
		.iter()
		.find(|(o, _)| o == &origin)
		.map(|(_, pem)| pem.as_slice());
	let native = sources::Native::new(
		&descriptor,
		pair["accessKeyId"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?,
		secrecy::SecretString::from(pair["secretAccessKey"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?),
		ca,
	)
	.map_err(unavailable)?;
	tx.commit().await.map_err(unavailable)?;
	drop(db);
	Ok((
		native.controlled(
			service
				.management
				.backpressure
				.gate(job.source, projection, job.config, job.credential)
				.await
				.map_err(unavailable)?,
		),
		projection,
	))
}
