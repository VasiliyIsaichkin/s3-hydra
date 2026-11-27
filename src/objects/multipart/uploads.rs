use super::{
	super::{ObjectService, model::unavailable},
	state,
};
use crate::s3::listing::{encode_key, successor};
use s3s::{S3Request, S3Result, dto::*};
use uuid::Uuid;

enum Entry {
	Upload { key: String, id: Uuid, created: i64 },
	Prefix(String),
}
impl Entry {
	fn key(&self) -> &str {
		match self {
			Self::Upload { key, .. } | Self::Prefix(key) => key,
		}
	}
	fn id(&self) -> Option<String> {
		match self {
			Self::Upload { id, .. } => Some(id.to_string()),
			Self::Prefix(_) => None,
		}
	}
}

pub async fn uploads(service: &ObjectService, req: S3Request<ListMultipartUploadsInput>, bucket: Uuid) -> S3Result<ListMultipartUploadsOutput> {
	let auth = state::authorization(&req)?;
	let input = req.input;
	if input.expected_bucket_owner.is_some() || input.request_payer.is_some() {
		return Err(s3s::s3_error!(NotImplemented));
	}
	let max = input.max_uploads.unwrap_or(1000);
	if !(0..=1000).contains(&max) {
		return Err(s3s::s3_error!(InvalidArgument));
	}
	let encoding = input.encoding_type.as_ref().map(|e| e.as_str()).unwrap_or("");
	if !matches!(encoding, "" | "url") {
		return Err(s3s::s3_error!(InvalidArgument));
	}
	let encoded = encoding == "url";
	let prefix = input.prefix.as_deref().unwrap_or("");
	let delimiter = input.delimiter.as_deref().unwrap_or("");
	let marker = input.key_marker.as_deref().unwrap_or("");
	let mut after = marker.as_bytes().to_vec();
	let mut same = input.key_marker.is_none();
	let mut after_id = None;
	let mut after_time = None;
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let owner = state::principal(&tx, &auth, bucket, "list_multipart").await?;
	if input.key_marker.is_some()
		&& let Some(upload) = &input.upload_id_marker
	{
		let id = Uuid::parse_str(upload).map_err(|_| s3s::s3_error!(InvalidArgument))?;
		let row = tx
			.query_opt(
				"SELECT created_at::text FROM multipart_upload WHERE logical_upload_id=$1 AND bucket_id=$2 AND principal_id=$3 AND key_bytes=$4",
				&[&id, &bucket, &owner, &after],
			)
			.await
			.map_err(unavailable)?
			.ok_or_else(|| s3s::s3_error!(InvalidArgument))?;
		after_time = Some(row.get::<_, String>(0));
		after_id = Some(id);
		same = true;
	}
	let mut entries = Vec::new();
	let mut exhausted = max == 0;
	while !exhausted && entries.len() <= max as usize {
		let rows = tx
			.query(
				r#"SELECT logical_upload_id,key_bytes,created_at::text,floor(extract(epoch FROM created_at))::bigint
	 FROM multipart_upload WHERE bucket_id=$1 AND principal_id=$2 AND state IN ('open','paused','completing')
	 AND substring(key_bytes FOR octet_length($3::bytea))=$3 AND (key_bytes>$4 OR (key_bytes=$4 AND $5
	 AND ($6::uuid IS NULL OR (created_at,logical_upload_id)>($7::text::timestamptz,$6))))
	 ORDER BY key_bytes,created_at,logical_upload_id LIMIT 128"#,
				&[&bucket, &owner, &prefix.as_bytes(), &after, &same, &after_id, &after_time],
			)
			.await
			.map_err(unavailable)?;
		if rows.is_empty() {
			break;
		}
		exhausted = rows.len() < 128;
		for row in &rows {
			let id: Uuid = row.get(0);
			let key = String::from_utf8(row.get(1)).map_err(unavailable)?;
			if !delimiter.is_empty()
				&& let Some(index) = key[prefix.len()..].find(delimiter)
			{
				let common = key[..prefix.len() + index + delimiter.len()].to_owned();
				if common.as_bytes() > marker.as_bytes() {
					entries.push(Entry::Prefix(common.clone()));
				}
				if let Some(next) = successor(common.as_bytes()) {
					after = next;
					after_id = None;
					after_time = None;
					same = true;
					exhausted = false;
				} else {
					exhausted = true;
				}
				break;
			}
			after = key.as_bytes().to_vec();
			after_id = Some(id);
			after_time = Some(row.get::<_, String>(2));
			same = true;
			entries.push(Entry::Upload { key, id, created: row.get(3) });
			if entries.len() > max as usize {
				break;
			}
		}
	}
	let truncated = entries.len() > max as usize;
	entries.truncate(max as usize);
	let next_key = truncated.then(|| entries.last().map(|entry| encode_key(entry.key(), encoded))).flatten();
	let next_id = if truncated { entries.last().and_then(Entry::id) } else { None };
	let mut uploads = Vec::new();
	let mut prefixes = Vec::new();
	for entry in entries {
		match entry {
			Entry::Upload { key, id, created } => uploads.push(MultipartUpload {
				key: Some(encode_key(&key, encoded)),
				upload_id: Some(id.to_string()),
				initiated: Some(state::timestamp(created)?),
				..Default::default()
			}),
			Entry::Prefix(key) => prefixes.push(CommonPrefix {
				prefix: Some(encode_key(&key, encoded)),
			}),
		}
	}
	Ok(ListMultipartUploadsOutput {
		bucket: Some(input.bucket),
		prefix: input.prefix.map(|v| encode_key(&v, encoded)),
		delimiter: input.delimiter.map(|v| encode_key(&v, encoded)),
		encoding_type: input.encoding_type,
		key_marker: input.key_marker.map(|v| encode_key(&v, encoded)),
		upload_id_marker: input.upload_id_marker,
		max_uploads: Some(max),
		is_truncated: Some(truncated),
		next_key_marker: next_key,
		next_upload_id_marker: next_id,
		uploads: Some(uploads),
		common_prefixes: Some(prefixes),
		..Default::default()
	})
}
