use super::{ObjectService, model::unavailable, registry::Source};
use crate::state::types::Lease;
use s3s::{
	S3Result,
	dto::{ETag, ETagCondition, PutObjectInput},
};

#[derive(Clone, Default, serde::Serialize)]
pub struct TargetConditions {
	pub if_match: Option<String>,
	pub if_none_match: Option<String>,
}

pub async fn select(service: &ObjectService, lease: &Lease, sources: &mut [Source], input: &PutObjectInput) -> S3Result<(Source, TargetConditions)> {
	for index in 0..sources.len() {
		let conditions = match put(service, lease, &sources[index], input).await {
			Ok(conditions) => conditions,
			Err(error) if error.code().as_str() == "ServiceUnavailable" => continue,
			Err(error) => return Err(error),
		};
		sources.swap(0, index);

		return Ok((sources[0].clone(), conditions));
	}

	Err(s3s::s3_error!(ServiceUnavailable))
}

pub async fn put(service: &ObjectService, lease: &Lease, source: &Source, input: &PutObjectInput) -> S3Result<TargetConditions> {
	if input.if_match.is_none() && input.if_none_match.is_none() {
		return Ok(TargetConditions::default());
	}
	let db = service.pools.foreground.get().await.map_err(unavailable)?;
	let row = db
		.query_opt(
			"SELECT h.state,r.logical_etag,r.id FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2",
			&[&lease.bucket, &lease.key],
		)
		.await
		.map_err(unavailable)?;
	if row.as_ref().is_some_and(|r| r.get::<_, String>(0) == "conflict") {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let existing = row.as_ref().filter(|r| r.get::<_, String>(0) != "deleted");
	let current = existing
		.map(|r| {
			r.get::<_, Option<String>>(1)
				.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))
				.and_then(|e| ETag::parse_http_header(e.as_bytes()).map_err(unavailable))
		})
		.transpose()?;
	let match_failed = input.if_match.as_ref().is_some_and(|c| match (&current, c) {
		(Some(_), ETagCondition::Any) => false,
		(Some(etag), c) => !c.matches_strong(etag),
		_ => true,
	});
	let none_failed = input.if_none_match.as_ref().is_some_and(|c| match (&current, c) {
		(Some(_), ETagCondition::Any) => true,
		(Some(etag), c) => c.matches_weak(etag),
		_ => false,
	});
	if match_failed || none_failed {
		return Err(s3s::s3_error!(PreconditionFailed));
	}
	let native = if let Some(row) = existing {
		db.query_opt(
			"SELECT native_etag FROM replica_state WHERE revision_id=$1 AND source_id=$2 AND state='verified'",
			&[&row.get::<_, uuid::Uuid>(2), &source.id],
		)
		.await
		.map_err(unavailable)?
		.and_then(|r| r.get::<_, Option<String>>(0))
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?
	} else {
		return Ok(TargetConditions {
			if_match: None,
			if_none_match: Some("*".into()),
		});
	};
	Ok(TargetConditions {
		if_match: Some(native),
		if_none_match: None,
	})
}
