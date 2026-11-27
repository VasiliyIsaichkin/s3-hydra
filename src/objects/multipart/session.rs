use super::{
	super::{
		ObjectService,
		model::{Properties, unavailable},
		registry::Source,
	},
	state,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use futures_util::StreamExt;
use s3s::{S3Request, S3Result, dto::*};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

pub async fn create(service: Arc<ObjectService>, req: S3Request<CreateMultipartUploadInput>, bucket: Uuid) -> S3Result<CreateMultipartUploadOutput> {
	for name in req.headers.keys().map(|h| h.as_str()) {
		if name.starts_with("x-amz-server-side-encryption")
			|| name.starts_with("x-amz-object-lock-")
			|| name.starts_with("x-amz-grant-")
			|| matches!(
				name,
				"x-amz-acl"
					| "x-amz-tagging"
					| "x-amz-storage-class"
					| "content-language"
					| "expires" | "x-amz-website-redirect-location"
					| "x-amz-request-payer"
					| "x-amz-expected-bucket-owner"
			) {
			return Err(s3s::s3_error!(NotImplemented));
		}
	}
	crate::state::types::ObjectKey::new(req.input.key.as_bytes().to_vec()).map_err(|_| s3s::s3_error!(InvalidArgument))?;
	let auth = state::authorization(&req)?;
	let checksum = match req.input.checksum_algorithm.as_ref() {
		Some(algorithm) => Some(super::super::checksum::Contract::parse(
			algorithm.as_str(),
			req.input.checksum_type.as_ref().map(|t| t.as_str()),
		)?),
		None if req.input.checksum_type.is_some() => return Err(s3s::s3_error!(InvalidRequest)),
		None => None,
	};
	if let Some(contract) = &checksum {
		super::super::checksum::require(&service, bucket, contract).await?;
	}
	let _slot = service.requests.clone().try_acquire_owned().map_err(|_| s3s::s3_error!(SlowDown))?;
	super::super::capabilities::require(&service, bucket, "staging_preserves_current", "Multipart", "functional_positive_negative").await?;
	super::super::capabilities::history_for_write(&service, bucket).await?;
	let sources = service.registry.sources(&service, bucket).await?;
	let properties = Properties {
		content_type: Some(
			req.input
				.content_type
				.as_ref()
				.map(ToString::to_string)
				.unwrap_or_else(|| "binary/octet-stream".to_owned()),
		),
		content_encoding: req.input.content_encoding.clone(),
		content_disposition: req.input.content_disposition.clone(),
		cache_control: req.input.cache_control.clone(),
		metadata: req.input.metadata.clone().unwrap_or_default(),
	};
	let id = Uuid::new_v4();
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	crate::state::operations::configuration_guard(&tx, bucket)
		.await
		.map_err(|_| s3s::s3_error!(OperationAborted))?;
	let owner = state::principal(&tx, &auth, bucket, "multipart_write").await?;
	let mut policy: serde_json::Value = tx
		.query_one("SELECT to_jsonb(p) FROM bucket_policy p WHERE bucket_id=$1", &[&bucket])
		.await
		.map_err(unavailable)?
		.get(0);
	let mut native_sources = serde_json::Map::new();
	for source in &sources {
		let profile: Uuid = tx
			.query_one(
				"SELECT s.credential_id FROM source_connection s JOIN bucket_source b ON b.source_id=s.id
			 WHERE s.id=$1 AND s.config_generation=$2 AND b.bucket_id=$3 AND b.desired_enabled AND b.applied_state='active'
			 FOR SHARE OF s,b",
				&[&source.id, &source.config, &bucket],
			)
			.await
			.map_err(unavailable)?
			.get(0);
		native_sources.insert(
			source.id.to_string(),
			serde_json::json!({"descriptor":source.native.descriptor,"credentialProfile":profile}),
		);
	}
	policy["nativeSources"] = serde_json::Value::Object(native_sources);
	let parents = crate::state::operations::parents(&*tx, bucket, req.input.key.as_bytes())
		.await
		.map_err(unavailable)?;
	tx.execute("INSERT INTO multipart_upload(logical_upload_id,bucket_id,key_bytes,principal_id,state,metadata,policy_context,expected_parents,anchor_sources,created_by_material,checksum_contract,completion_contract_version) VALUES($1,$2,$3,$4,'creating',$5,$6,$7,'{}',$8,$9,2)",
		&[&id,&bucket,&req.input.key.as_bytes(),&owner,&serde_json::to_value(&properties).map_err(unavailable)?,&policy,&parents,&auth.material,&checksum.as_ref().map(serde_json::to_value).transpose().map_err(unavailable)?]).await.map_err(unavailable)?;
	for source in &sources {
		tx.execute("INSERT INTO multipart_source(upload_id,source_id,native_upload_id,native_part_etags,generation,config_generation,credential_generation,state) VALUES($1,$2,NULL,'{}',0,$3,$4,'prepared')",
			&[&id,&source.id,&source.config,&source.credential]).await.map_err(unavailable)?;
	}
	state::commit(&service, tx, id, None).await?;
	drop(db);
	let mut creates = futures_util::stream::FuturesUnordered::new();
	for source in sources {
		creates.push(open(&service, &req, bucket, id, &properties, checksum.as_ref(), source));
	}
	let mut ready = Vec::new();
	let mut failure = None;
	while let Some(result) = creates.next().await {
		match result {
			Ok(Some(source)) => ready.push(source),
			Ok(None) => {}
			Err(error) => failure = Some(error),
		}
	}
	drop(creates);
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let allowed = state::principal(&tx, &auth, bucket, "multipart_write").await;
	if ready.is_empty() || allowed.is_err() || failure.is_some() {
		tx.execute(
			"UPDATE multipart_upload SET state='aborting',generation=generation+1 WHERE logical_upload_id=$1 AND state='creating' AND generation=0",
			&[&id],
		)
		.await
		.map_err(unavailable)?;
		tx.execute("UPDATE multipart_source SET state=CASE WHEN state='prepared' THEN 'rejected' WHEN native_upload_id IS NOT NULL THEN 'abort_pending' ELSE 'cleanup_unknown' END WHERE upload_id=$1 AND state NOT IN ('rejected','aborted','cleanup_leased')",&[&id]).await.map_err(unavailable)?;
		state::commit(&service, tx, id, None).await?;
		return Err(allowed.err().or(failure).unwrap_or_else(|| s3s::s3_error!(ServiceUnavailable)));
	}
	let changed=tx.execute(
		"UPDATE multipart_upload SET state='open',anchor_sources=$2,last_activity_at=clock_timestamp() WHERE logical_upload_id=$1 AND state='creating' AND generation=0",
		&[&id, &ready],
	)
	.await
	.map_err(unavailable)?;
	if changed != 1 {
		return Err(s3s::s3_error!(OperationAborted));
	}
	state::commit(&service, tx, id, None).await?;
	Ok(CreateMultipartUploadOutput {
		bucket: Some(req.input.bucket),
		key: Some(req.input.key),
		upload_id: Some(id.to_string()),
		checksum_algorithm: checksum.as_ref().map(|c| ChecksumAlgorithm::from(c.algorithm.name().to_owned())),
		checksum_type: checksum.as_ref().map(|c| ChecksumType::from(c.kind.wire().to_owned())),
		..Default::default()
	})
}

async fn open(
	service: &ObjectService,
	req: &S3Request<CreateMultipartUploadInput>,
	bucket: Uuid,
	id: Uuid,
	properties: &Properties,
	checksum: Option<&super::super::checksum::Contract>,
	source: Source,
) -> S3Result<Option<Uuid>> {
	let auth = state::authorization(req)?;
	let key = &req.input.key;
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let projection = crate::state::auxiliary_receipts::guard(&tx, Some(source.projection))
		.await
		.map_err(unavailable)?;
	let session = state::lock(&tx, &auth, bucket, key, &id.to_string(), "multipart_write").await?;
	if session.closed {
		return Err(s3s::s3_error!(OperationAborted));
	}
	service.management.recovery.check(&*tx).await.map_err(unavailable)?;
	if session.state != "creating" || session.generation != 0 {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let dispatched = tx
		.execute(
			"UPDATE multipart_source SET state='create_dispatched',updated_at=clock_timestamp() WHERE upload_id=$1 AND source_id=$2 AND state='prepared'",
			&[&id, &source.id],
		)
		.await
		.map_err(unavailable)?;
	if dispatched != 1 {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let receipt_key = crate::state::auxiliary_receipts::Key {
		kind: "create",
		subject: id,
		source: source.id,
		ordinal: 0,
	};
	crate::state::auxiliary_receipts::prepare(
		&tx,
		receipt_key,
		projection,
		&serde_json::json!({"bucket":bucket,"key":key,"config":source.config,"credential":source.credential,"properties":properties,"checksum":checksum}),
	)
	.await
	.map_err(unavailable)?;
	state::commit(service, tx, id, None).await?;
	drop(db);
	let result = tokio::time::timeout(
		Duration::from_secs(5),
		source
			.native
			.client
			.create_multipart_upload()
			.bucket(&source.native.descriptor.bucket)
			.key(key)
			.set_content_type(properties.content_type.clone())
			.set_content_encoding(properties.content_encoding.clone())
			.set_content_disposition(properties.content_disposition.clone())
			.set_cache_control(properties.cache_control.clone())
			.set_metadata(Some(properties.metadata.clone()))
			.set_checksum_algorithm(checksum.map(|c| aws_sdk_s3::types::ChecksumAlgorithm::from(c.algorithm.name())))
			.set_checksum_type(checksum.map(|c| aws_sdk_s3::types::ChecksumType::from(c.kind.wire())))
			.send(),
	)
	.await;
	let (native, phase, error) = match result {
		Ok(Ok(result)) if result.upload_id.as_ref().is_some_and(|id| !id.is_empty()) => (result.upload_id, "open", None),
		Ok(Err(error)) => {
			let definitive = super::super::native_failure::definitive(&error, error.code(), error.raw_response().map(|r| r.status().as_u16()));
			(
				None,
				if definitive { "rejected" } else { "indeterminate" },
				Some(super::super::native_failure::safe_code(&error, error.code()).to_owned()),
			)
		}
		_ => (None, "indeterminate", Some("CreateOutcomeUnknown".to_owned())),
	};
	crate::state::auxiliary_receipts::record(
		&service.pools.foreground,
		receipt_key,
		&serde_json::json!({"phase":phase,"nativeUpload":native,"error":error}),
	)
	.await
	.map_err(unavailable)?;
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let active: bool = tx
		.query_one(
			"SELECT state='creating' AND generation=0 FROM multipart_upload WHERE logical_upload_id=$1 FOR UPDATE",
			&[&id],
		)
		.await
		.map_err(unavailable)?
		.get(0);
	let phase = if active || phase == "rejected" {
		phase
	} else if native.is_some() {
		"abort_pending"
	} else {
		"cleanup_unknown"
	};
	let saved = crate::state::auxiliary_receipts::finalize_create(&tx, receipt_key, native.as_deref(), phase, error.as_deref())
		.await
		.map_err(unavailable)?;
	if !saved {
		return Err(s3s::s3_error!(OperationAborted));
	}
	state::commit(service, tx, id, None).await?;
	Ok(if active { native.map(|_| source.id) } else { None })
}
