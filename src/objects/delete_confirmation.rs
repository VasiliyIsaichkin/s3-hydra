use super::{ObjectService, delete_state::Receipt, model::unavailable, registry::Source};
use s3s::S3Result;
use uuid::Uuid;

/// Completed DELETE and observed absence are different from an unknown response.
/// No synthetic object or native VersionId is created for a no-op deletion.
pub async fn confirm(service: &ObjectService, source: &Source, operation: Uuid, key: &str, copy: &mut Receipt) -> S3Result<()> {
	if copy.marker && copy.version.is_some() {
		return Ok(());
	}
	let mode: Option<String> = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_one("SELECT policy_context->>'effectiveVersioning' FROM operation WHERE id=$1", &[&operation])
		.await
		.map_err(unavailable)?
		.get(0);
	if !matches!(mode.as_deref(), Some("enabled" | "suspended")) {
		return Ok(());
	}
	let list = source
		.native
		.client
		.list_object_versions()
		.bucket(&source.native.descriptor.bucket)
		.prefix(key)
		.max_keys(32)
		.send()
		.await
		.map_err(unavailable)?;
	if let Some(marker) = list.delete_markers().iter().find(|m| m.key() == Some(key) && m.is_latest() == Some(true)) {
		let version = marker.version_id().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
		let head = source
			.native
			.client
			.head_object()
			.bucket(&source.native.descriptor.bucket)
			.key(key)
			.version_id(version)
			.send()
			.await;
		if head.is_err_and(|e| {
			e.raw_response()
				.is_some_and(|r| r.status().as_u16() == 405 && r.headers().get("x-amz-delete-marker") == Some("true"))
		}) {
			copy.marker = true;
			copy.version = Some(version.to_owned());
		}
	} else if list.is_truncated() != Some(true)
		&& !list.versions().iter().any(|v| v.key() == Some(key))
		&& !list.delete_markers().iter().any(|m| m.key() == Some(key))
	{
		let head = source
			.native
			.client
			.head_object()
			.bucket(&source.native.descriptor.bucket)
			.key(key)
			.send()
			.await;
		copy.absent = head.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404));
	}
	Ok(())
}

pub async fn record(service: &ObjectService, copy: &Receipt) -> S3Result<()> {
	if !copy.absent && !(copy.marker && copy.version.is_some()) {
		return Ok(());
	}
	let proof = serde_json::json!({"knownAbsent":copy.absent,"deleteMarker":copy.marker,"versionId":copy.version});
	service.pools.foreground.get().await.map_err(unavailable)?.execute(
		"UPDATE mutation_attempt SET native_result=native_result||$2,updated_at=clock_timestamp() WHERE id=$1 AND source_id=$3 AND config_generation=$4 AND credential_generation=$5 AND request_phase='native_completed' AND native_result->>'kind'='delete' AND native_result->>'knownAbsent' IS DISTINCT FROM 'true' AND NOT(native_result->>'deleteMarker'='true' AND native_result->>'versionId' IS NOT NULL)",
		&[&copy.attempt,&proof,&copy.source,&copy.config,&copy.credential],
	).await.map_err(unavailable)?;
	Ok(())
}

pub async fn recover(service: &ObjectService, operation: Uuid, attempt: Uuid) -> S3Result<()> {
	let row = service
		.pools
		.background
		.get()
		.await
		.map_err(unavailable)?
		.query_opt(
			r#"SELECT o.bucket_id,o.key_bytes,m.source_id,m.config_generation,m.credential_generation,m.native_result
	 FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id
	 WHERE o.id=$1 AND (o.kind='delete' OR m.expected_native_state->>'selectionOnly'='true') AND m.id=$2 AND m.request_phase='native_completed'
	 AND m.native_result->>'deleteMarker'='false' AND m.native_result->>'knownAbsent' IS DISTINCT FROM 'true'
	 AND o.policy_context->>'effectiveVersioning' IN ('enabled','suspended')"#,
			&[&operation, &attempt],
		)
		.await
		.map_err(unavailable)?;
	let Some(row) = row else {
		return Ok(());
	};
	let bucket: Uuid = row.get(0);
	let key = String::from_utf8(row.get(1)).map_err(unavailable)?;
	let source_id: Uuid = row.get(2);
	let config: i64 = row.get(3);
	let credential: i64 = row.get(4);
	let receipt: serde_json::Value = row.get(5);
	let source = service
		.registry
		.sources(service, bucket)
		.await?
		.into_iter()
		.find(|s| s.id == source_id && s.config == config && s.credential == credential)
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let mut copy = Receipt {
		attempt,
		source: source_id,
		config,
		credential,
		version: receipt["versionId"].as_str().map(str::to_owned),
		marker: false,
		absent: false,
	};
	confirm(service, &source, operation, &key, &mut copy).await?;
	record(service, &copy).await
}
