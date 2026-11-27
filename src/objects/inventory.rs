use super::{
	ObjectService,
	model::{PayloadFacts, Properties, unavailable},
	registry::Source,
	state,
};
use md5::Md5;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

pub(super) struct Job {
	pub binding: Uuid,
	pub operation: Uuid,
	pub bucket: Uuid,
	pub source: Uuid,
	pub token: i64,
	pub config: i64,
	pub credential: i64,
	pub observer_epoch: i64,
	pub(crate) cursor: Option<String>,
	pub(super) history: bool,
}
struct Renewal(tokio::task::JoinHandle<()>);
impl Drop for Renewal {
	fn drop(&mut self) {
		self.0.abort();
	}
}

/// One bounded page per claim. A second instance can reclaim an expired job.
pub async fn pending(service: &Arc<ObjectService>) -> s3s::S3Result<()> {
	if !service.management.recovery.permits_native_background() {
		return Ok(());
	}
	let Some(_admission) = service.management.lifecycle.admit() else {
		return Ok(());
	};
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	db.execute("INSERT INTO inventory_job(binding_id,operation_id,config_generation,credential_generation,import_history) SELECT b.id,o.id,s.config_generation,c.generation,p.import_existing_versions FROM bucket_source b JOIN bucket_policy p ON p.bucket_id=b.bucket_id JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id JOIN source_operation o ON o.source_id=s.id AND o.bucket_id=b.bucket_id AND o.kind='source_attach' AND o.state='running' WHERE b.applied_state='initializing' AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted AND NOT EXISTS(SELECT 1 FROM native_policy_application a JOIN virtual_bucket v ON v.id=a.bucket_id WHERE a.bucket_id=b.bucket_id AND a.source_id=b.source_id AND a.desired_revision=v.policy_revision AND a.state<>'applied') ON CONFLICT(binding_id) DO NOTHING", &[]).await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	if !tx
		.query_one(
			"SELECT NOT EXISTS(SELECT 1 FROM peer_local_state WHERE enabled AND site_id<>primary_site_id)",
			&[],
		)
		.await
		.map_err(unavailable)?
		.get::<_, bool>(0)
	{
		return Ok(());
	}
	let row=tx.query_opt("WITH candidate AS (SELECT binding_id FROM inventory_job WHERE state IN ('ready','leased') AND next_attempt_at<=clock_timestamp() AND EXISTS(SELECT 1 FROM bucket_source b JOIN virtual_bucket v ON v.id=b.bucket_id WHERE b.id=inventory_job.binding_id AND b.desired_enabled AND b.applied_state='initializing' AND NOT EXISTS(SELECT 1 FROM native_policy_application a WHERE a.bucket_id=b.bucket_id AND a.source_id=b.source_id AND a.desired_revision=v.policy_revision AND a.state<>'applied')) AND (lease_until IS NULL OR lease_until<=clock_timestamp()) ORDER BY next_attempt_at,binding_id FOR UPDATE SKIP LOCKED LIMIT 1) UPDATE inventory_job j SET state='leased',lease_owner=$1,lease_token=lease_token+1,lease_until=clock_timestamp()+interval '60 seconds' FROM candidate c,bucket_source b WHERE j.binding_id=c.binding_id AND b.id=j.binding_id RETURNING j.binding_id,j.operation_id,b.bucket_id,b.source_id,j.lease_token,j.config_generation,j.credential_generation,j.cursor,j.import_history,b.mode_epoch", &[&service.instance]).await.map_err(unavailable)?;
	let Some(row) = row else { return Ok(()) };
	let job = Job {
		binding: row.get(0),
		operation: row.get(1),
		bucket: row.get(2),
		source: row.get(3),
		token: row.get(4),
		config: row.get(5),
		credential: row.get(6),
		cursor: row.get(7),
		history: row.get(8),
		observer_epoch: row.get(9),
	};
	tx.commit().await.map_err(unavailable)?;
	drop(db);
	let renewal_service = service.clone();
	let binding = job.binding;
	let token = job.token;
	let _renewal = Renewal(tokio::spawn(async move {
		loop {
			tokio::time::sleep(Duration::from_secs(20)).await;
			let Ok(db) = renewal_service.pools.background.get().await else {
				break;
			};
			match db.execute("UPDATE inventory_job SET lease_until=clock_timestamp()+interval '60 seconds' WHERE binding_id=$1 AND lease_owner=$2 AND lease_token=$3 AND lease_until>clock_timestamp()", &[&binding,&renewal_service.instance,&token]).await {Ok(1)=>{},_=>break}
		}
	}));
	let result = page(service, &job).await;
	if result.is_err() {
		let db = service.pools.background.get().await.map_err(unavailable)?;
		db.execute("UPDATE inventory_job SET state='ready',lease_until=NULL,last_error='InventoryPageUnavailable',next_attempt_at=clock_timestamp()+interval '2 seconds' WHERE binding_id=$1 AND lease_owner=$2 AND lease_token=$3", &[&job.binding,&service.instance,&job.token]).await.map_err(unavailable)?;
	}
	result
}

async fn page(service: &Arc<ObjectService>, job: &Job) -> s3s::S3Result<()> {
	let source = service
		.registry
		.load(service, job.bucket, true)
		.await?
		.into_iter()
		.find(|s| s.id == job.source && s.config == job.config && s.credential == job.credential)
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	if job.history || super::version_mode::resolve(service, job.bucket).await? != super::version_mode::Mode::Never {
		let (complete, count) = super::inventory_history::page(service, job, &source).await?;
		return finish(service, job, &source, None, !complete, count, None).await;
	}
	let listing = source
		.native
		.client
		.list_objects_v2()
		.bucket(&source.native.descriptor.bucket)
		.max_keys(32)
		.set_continuation_token(job.cursor.clone())
		.send()
		.await
		.map_err(unavailable)?;
	for object in listing.contents() {
		let key = object.key().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
		import(service, &source, job.bucket, key).await?;
	}
	let more = listing.is_truncated() == Some(true);
	let cursor = listing.next_continuation_token().map(str::to_owned);
	if more && (cursor.is_none() || cursor == job.cursor) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	finish(service, job, &source, cursor, more, listing.contents().len() as i64, Some(listing.contents())).await
}

async fn finish(
	service: &ObjectService,
	job: &Job,
	source: &Source,
	cursor: Option<String>,
	more: bool,
	count: i64,
	objects: Option<&[aws_sdk_s3::types::Object]>,
) -> s3s::S3Result<()> {
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	tx.query_one("SELECT id FROM virtual_bucket WHERE id=$1 AND NOT deleted FOR UPDATE", &[&job.bucket])
		.await
		.map_err(unavailable)?;
	let guard=tx.query_opt("SELECT j.binding_id FROM inventory_job j JOIN bucket_source b ON b.id=j.binding_id JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE j.binding_id=$1 AND j.lease_owner=$2 AND j.lease_token=$3 AND j.lease_until>clock_timestamp() AND s.config_generation=$4 AND c.generation=$5 AND b.applied_state='initializing' AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted FOR UPDATE OF j,b FOR SHARE OF s,c", &[&job.binding,&service.instance,&job.token,&job.config,&job.credential]).await.map_err(unavailable)?;
	if guard.is_none() {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let missing:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM required_capability r WHERE r.bucket_id=$1 AND (cardinality(r.required_evidence)=0 OR EXISTS(SELECT 1 FROM unnest(r.required_evidence) level WHERE NOT EXISTS(SELECT 1 FROM capability_evidence e WHERE e.source_id=$2 AND e.config_generation=$3 AND e.credential_generation=$4 AND e.feature=r.feature AND e.operation=r.operation AND e.state='supported' AND e.evidence_level=level))))", &[&job.bucket,&source.id,&job.config,&job.credential]).await.map_err(unavailable)?.get(0);
	if missing {
		return Err(s3s::s3_error!(OperationAborted));
	}
	super::observation::initial::remember(&tx, job, objects, more, cursor.as_deref()).await?;
	tx.execute("UPDATE inventory_job SET cursor=$4,state=$5,lease_until=NULL,last_error=NULL,next_attempt_at=clock_timestamp(),objects_verified=objects_verified+$6 WHERE binding_id=$1 AND lease_owner=$2 AND lease_token=$3", &[&job.binding,&service.instance,&job.token,&cursor,&if more {"ready"} else {"complete"},&count]).await.map_err(unavailable)?;
	if !more {
		tx.execute("UPDATE bucket_source SET applied_state='active' WHERE id=$1", &[&job.binding])
			.await
			.map_err(unavailable)?;
		tx.execute(
			"UPDATE source_operation SET state='succeeded',report=$2 WHERE id=$1",
			&[
				&job.operation,
				&serde_json::json!({"schemaVersion":1,"initialInventory":"complete","catalogReady":true}),
			],
		)
		.await
		.map_err(unavailable)?;
		tx.execute("UPDATE virtual_bucket v SET state='active',inventory_complete=NOT EXISTS(SELECT 1 FROM bucket_source b WHERE b.bucket_id=v.id AND b.desired_enabled AND b.applied_state<>'active') WHERE v.id=$1", &[&job.bucket]).await.map_err(unavailable)?;
		if let Some(context) = crate::replication::journal::context(&tx).await.map_err(unavailable)? {
			crate::replication::config::capture(&tx, &service.management.keyring, "buckets", job.bucket, Uuid::new_v4())
				.await
				.map_err(unavailable)?;
			crate::replication::capture::binding(&tx, context, job.binding).await.map_err(unavailable)?;
			crate::replication::capture::catalog(&tx, context, job.bucket).await.map_err(unavailable)?;
		}
	}
	crate::state::commit(tx).await.map_err(unavailable)
}

async fn import(service: &Arc<ObjectService>, source: &Source, bucket: Uuid, key: &str) -> s3s::S3Result<()> {
	super::capabilities::history_for_write(service, bucket).await?;
	let db = service.pools.background.get().await.map_err(unavailable)?;
	let exists: bool = db
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM object_head WHERE bucket_id=$1 AND key_bytes=$2)",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	drop(db);
	if exists {
		return super::inventory_merge::existing(service, source, bucket, key).await;
	}
	let lease = state::prepare(
		service,
		bucket,
		key,
		Sha256::digest(serde_json::to_vec(&("initial_inventory", source.id, key)).map_err(unavailable)?).into(),
	)
	.await?;
	let _renewal = state::renew(service.clone(), lease.clone());
	let result = import_new(service, source, &lease, key).await;
	if result.is_err() {
		// Native IO here is read-only. A rolled-back catalog write must not leave
		// an unpublished Key locked until expiry. A committed revision is preserved
		// by the existing state guard, including an ambiguous PG commit reply.
		let _ = state::failed(service, &lease).await;
	}
	result
}

async fn import_new(service: &ObjectService, source: &Source, lease: &crate::state::types::Lease, key: &str) -> s3s::S3Result<()> {
	let bucket = lease.bucket;
	let (facts, etag, version, modified) = read(source, key, service).await?;
	let mut db = service.pools.background.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	crate::state::operations::lock_lease(&tx, lease).await.map_err(unavailable)?;
	let current=tx.query_opt("SELECT s.id FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id WHERE s.id=$1 AND s.config_generation=$2 AND c.generation=$3 AND NOT s.deleted AND NOT c.deleted FOR SHARE OF s,c", &[&source.id,&source.config,&source.credential]).await.map_err(unavailable)?;
	if current.is_none() {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let revision = Uuid::new_v4();
	let logical_version = Uuid::new_v4();
	tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,bytes_count,sha256,logical_etag,logical_last_modified,metadata,origin_source_id,policy_context,logical_order) SELECT $2,bucket_id,key_bytes,key_hash,$3,'put',$4,$5,$6,to_timestamp($7::double precision),$8,$9,policy_context,1 FROM operation WHERE id=$1", &[&lease.operation,&revision,&logical_version,&facts.size,&facts.sha256,&facts.etag,&modified,&serde_json::to_value(&facts.properties).map_err(unavailable)?,&source.id]).await.map_err(unavailable)?;
	crate::state::versions::register(&tx, revision).await.map_err(unavailable)?;
	tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,verified_size,verified_hash,state,last_verified) VALUES($1,$2,$3,$4,$5,$6,$7,'verified',clock_timestamp())", &[&revision,&source.id,&logical_version,&version,&etag,&facts.size,&facts.sha256]).await.map_err(unavailable)?;
	crate::state::aliases::record(&tx, revision, source.id, version.as_deref(), Some(&etag))
		.await
		.map_err(unavailable)?;
	tx.execute("INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state,catalog_generation) SELECT bucket_id,key_bytes,key_hash,$2,'live',1 FROM operation WHERE id=$1", &[&lease.operation,&revision]).await.map_err(unavailable)?;
	tx.execute(
		"UPDATE operation SET state='committed',result_revision_id=$2,record_version=record_version+1 WHERE id=$1",
		&[&lease.operation, &revision],
	)
	.await
	.map_err(unavailable)?;
	super::inventory_merge::queue(&tx, bucket, revision, source.id).await?;
	let payload = serde_json::to_vec(&serde_json::json!({"schemaVersion":1,"operationId":lease.operation,"revisionId":revision,"originSourceId":source.id}))
		.map_err(unavailable)?;
	crate::state::outbox::insert(
		&tx,
		&crate::state::types::Event {
			id: Uuid::new_v4(),
			producer: lease.operation,
			kind: "ObjectImported",
			payload: &payload,
		},
	)
	.await
	.map_err(unavailable)?;
	tx.execute(
		"UPDATE object_lease SET expires_at=clock_timestamp(),phase='committed' WHERE operation_id=$1 AND token=$2",
		&[&lease.operation, &lease.token],
	)
	.await
	.map_err(unavailable)?;
	crate::state::commit(tx).await.map_err(unavailable)
}

pub(crate) async fn read(source: &Source, key: &str, service: &ObjectService) -> s3s::S3Result<(PayloadFacts, String, Option<String>, f64)> {
	read_selected(source, key, service, None).await
}

pub(crate) async fn read_selected(
	source: &Source,
	key: &str,
	service: &ObjectService,
	version: Option<&str>,
) -> s3s::S3Result<(PayloadFacts, String, Option<String>, f64)> {
	let _credits = tokio::time::timeout(Duration::from_secs(10), service.memory.clone().acquire_many_owned(1024 * 1024))
		.await
		.map_err(unavailable)?
		.map_err(unavailable)?;
	let head = source
		.native
		.client
		.head_object()
		.bucket(&source.native.descriptor.bucket)
		.key(key)
		.set_version_id(version.map(str::to_owned))
		.send()
		.await
		.map_err(unavailable)?;
	if version.is_some_and(|v| head.version_id.as_deref() != Some(v) && !(v == "null" && head.version_id.is_none())) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let selector = version.map(str::to_owned).or_else(|| head.version_id.clone());
	let etag = head.e_tag.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let size = head.content_length.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let modified = head.last_modified.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.as_secs_f64();
	service.budget.observe();
	let response = source
		.native
		.client
		.get_object()
		.bucket(&source.native.descriptor.bucket)
		.key(key)
		.set_version_id(selector.clone())
		.if_match(&etag)
		.send()
		.await
		.map_err(unavailable)?;
	if response.content_length != Some(size) || response.e_tag.as_deref() != Some(&etag) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	if selector
		.as_deref()
		.is_some_and(|v| response.version_id.as_deref() != Some(v) && !(v == "null" && response.version_id.is_none()))
	{
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let properties = Properties {
		content_type: response.content_type,
		content_encoding: response.content_encoding,
		content_disposition: response.content_disposition,
		cache_control: response.cache_control,
		metadata: response.metadata.unwrap_or_default(),
	};
	let mut body = response.body;
	let mut sha = Sha256::new();
	let mut md5 = Md5::new();
	let mut count = 0_i64;
	while let Some(chunk) = tokio::time::timeout(Duration::from_secs(5), body.next()).await.map_err(unavailable)? {
		let chunk = chunk.map_err(unavailable)?;
		if chunk.len() > 1024 * 1024 {
			return Err(s3s::s3_error!(SlowDown));
		}
		count = count.checked_add(chunk.len() as i64).ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
		if count > size {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		sha.update(&chunk);
		md5.update(&chunk);
	}
	if count != size {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	Ok((
		PayloadFacts {
			size,
			sha256: sha.finalize().to_vec(),
			etag: format!("\"{}\"", md5.finalize().iter().map(|b| format!("{b:02x}")).collect::<String>()),
			properties,
		},
		etag,
		selector,
		modified,
	))
}
