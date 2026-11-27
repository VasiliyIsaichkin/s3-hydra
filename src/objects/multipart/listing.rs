use super::super::checksum::Fields;
use super::{
	super::{ObjectService, model::unavailable},
	state,
};
use s3s::{S3Request, S3Result, dto::*};
use uuid::Uuid;

pub async fn parts(service: &ObjectService, req: S3Request<ListPartsInput>, bucket: Uuid) -> S3Result<ListPartsOutput> {
	if req.input.expected_bucket_owner.is_some()
		|| req.input.request_payer.is_some()
		|| req.input.sse_customer_algorithm.is_some()
		|| req.input.sse_customer_key.is_some()
		|| req.input.sse_customer_key_md5.is_some()
	{
		return Err(s3s::s3_error!(NotImplemented));
	}
	let auth = state::authorization(&req)?;
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let session = state::lock(&tx, &auth, bucket, &req.input.key, &req.input.upload_id, "list_multipart").await?;
	if !matches!(session.state.as_str(), "open" | "paused" | "completing") {
		return Err(s3s::s3_error!(NoSuchUpload));
	}
	let max = req.input.max_parts.unwrap_or(1000);
	let marker = req.input.part_number_marker.unwrap_or(0);
	if !(0..=1000).contains(&max) || !(0..=10000).contains(&marker) {
		return Err(s3s::s3_error!(InvalidArgument));
	}
	let rows = tx
		.query(
			"SELECT part_number,size,logical_etag,floor(extract(epoch FROM accepted_at))::bigint,checksum FROM multipart_part WHERE upload_id=$1 AND current AND part_number>$2 ORDER BY part_number LIMIT $3",
			&[&session.id, &marker, &if max == 0 { 0_i64 } else { i64::from(max) + 1 }],
		)
		.await
		.map_err(unavailable)?;
	let truncated = rows.len() > max as usize;
	let mut values = Vec::new();
	for r in rows.iter().take(max as usize) {
		let mut part = Part {
			part_number: Some(r.get(0)),
			size: Some(r.get(1)),
			e_tag: Some(ETag::Strong(r.get::<_, String>(2).trim_matches('"').into())),
			last_modified: Some(state::timestamp(r.get(3))?),
			..Default::default()
		};
		if let Some(value) = r.get::<_, Option<serde_json::Value>>(4) {
			part.set_checksum(&serde_json::from_value(value).map_err(unavailable)?);
		}
		values.push(part);
	}
	Ok(ListPartsOutput {
		bucket: Some(req.input.bucket),
		key: Some(req.input.key),
		upload_id: Some(req.input.upload_id),
		max_parts: Some(max),
		part_number_marker: Some(marker),
		next_part_number_marker: if truncated { values.last().and_then(|p| p.part_number) } else { None },
		is_truncated: Some(truncated),
		parts: Some(values),
		checksum_algorithm: session.checksum.as_ref().map(|c| ChecksumAlgorithm::from(c.algorithm.name().to_owned())),
		checksum_type: session.checksum.as_ref().map(|c| ChecksumType::from(c.kind.wire().to_owned())),
		..Default::default()
	})
}
