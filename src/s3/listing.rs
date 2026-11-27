use crate::objects::{ObjectService, model::unavailable};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use s3s::{S3Result, dto::*};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Cursor {
	key_id: Uuid,
	site: Uuid,
	bucket: Uuid,
	epoch: Uuid,
	prefix: String,
	delimiter: String,
	encoding: String,
	after: Vec<u8>,
	inclusive: bool,
}
pub fn successor(bytes: &[u8]) -> Option<Vec<u8>> {
	let mut end = bytes.to_vec();
	while let Some(last) = end.pop() {
		if last != 255 {
			end.push(last + 1);
			return Some(end);
		}
	}
	None
}
pub(crate) fn encode_key(value: &str, encoding: bool) -> String {
	if !encoding {
		return value.into();
	}
	let mut result = String::new();
	for byte in value.bytes() {
		if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
			result.push(byte as char)
		} else {
			result.push_str(&format!("%{byte:02X}"));
		}
	}
	result
}
pub async fn list(service: &ObjectService, bucket: Uuid, input: ListObjectsV2Input) -> S3Result<ListObjectsV2Output> {
	if input.optional_object_attributes.is_some() {
		return Err(s3s::s3_error!(NotImplemented));
	}
	let max = input.max_keys.unwrap_or(1000);
	if !(0..=1000).contains(&max) {
		return Err(s3s::s3_error!(InvalidArgument));
	}
	let prefix = input.prefix.clone().unwrap_or_default();
	let delimiter = input.delimiter.clone().unwrap_or_default();
	let encoding = input.encoding_type.as_ref().map(|e| e.as_str()).unwrap_or("").to_owned();
	if !matches!(encoding.as_str(), "" | "url") {
		return Err(s3s::s3_error!(InvalidArgument));
	}
	let db = service.pools.foreground.get().await.map_err(unavailable)?;
	let row = db
		.query_one("SELECT catalog_epoch,inventory_complete FROM virtual_bucket WHERE id=$1", &[&bucket])
		.await
		.map_err(unavailable)?;
	let epoch: Uuid = row.get(0);
	if !row.get::<_, bool>(1) {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let mut cursor = if let Some(token) = &input.continuation_token {
		if token.len() > 8192 {
			return Err(s3s::s3_error!(InvalidToken));
		}
		let (data, mac) = token.split_once('.').ok_or_else(|| s3s::s3_error!(InvalidToken))?;
		let bytes = URL_SAFE_NO_PAD.decode(data).map_err(|_| s3s::s3_error!(InvalidToken))?;
		let cursor: Cursor = serde_json::from_slice(&bytes).map_err(|_| s3s::s3_error!(InvalidToken))?;
		let supplied = URL_SAFE_NO_PAD.decode(mac).map_err(|_| s3s::s3_error!(InvalidToken))?;
		if service.management.keyring.verify_cursor(cursor.key_id, &bytes, &supplied).is_err()
			|| cursor.site != service.site
			|| cursor.bucket != bucket
			|| cursor.epoch != epoch
			|| cursor.prefix != prefix
			|| cursor.delimiter != delimiter
			|| cursor.encoding != encoding
		{
			return Err(s3s::s3_error!(InvalidToken));
		}
		cursor
	} else {
		Cursor {
			key_id: service.management.keyring.active,
			site: service.site,
			bucket,
			epoch,
			prefix: prefix.clone(),
			delimiter: delimiter.clone(),
			encoding: encoding.clone(),
			after: input.start_after.clone().unwrap_or_else(|| prefix.clone()).into_bytes(),
			inclusive: input.start_after.is_none(),
		}
	};
	let upper = successor(prefix.as_bytes());
	let mut contents = Vec::new();
	let mut prefixes = Vec::new();
	let mut count = 0;
	let mut truncated = false;
	'pages: loop {
		if max == 0 {
			break;
		}
		let rows=db.query("SELECT h.key_bytes,r.bytes_count,r.logical_etag,floor(extract(epoch FROM r.logical_last_modified))::bigint FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.state='live' AND (h.key_bytes>$2 OR ($3 AND h.key_bytes=$2)) AND h.key_bytes>=$4 AND ($5::bytea IS NULL OR h.key_bytes<$5) ORDER BY h.key_bytes LIMIT 128", &[&bucket,&cursor.after,&cursor.inclusive,&prefix.as_bytes(),&upper]).await.map_err(unavailable)?;
		if rows.is_empty() {
			break;
		}
		for row in rows {
			let bytes: Vec<u8> = row.get(0);
			if bytes < cursor.after || (!cursor.inclusive && bytes == cursor.after) {
				continue;
			}
			let key = String::from_utf8(bytes.clone()).map_err(unavailable)?;
			if !key.starts_with(&prefix) {
				break 'pages;
			}
			if count == max {
				truncated = true;
				break 'pages;
			}
			let common = if delimiter.is_empty() {
				None
			} else {
				key[prefix.len()..]
					.find(&delimiter)
					.map(|at| key[..prefix.len() + at + delimiter.len()].to_owned())
			};
			if let Some(common) = common {
				// Seek past the whole common prefix, rather than scanning its children.
				let next = successor(common.as_bytes()).ok_or_else(|| s3s::s3_error!(InvalidArgument))?;
				cursor.after = next;
				cursor.inclusive = true;
				if input.start_after.as_ref().is_some_and(|marker| common.as_bytes() <= marker.as_bytes()) {
					continue;
				}
				prefixes.push(CommonPrefix {
					prefix: Some(encode_key(&common, encoding == "url")),
				});
			} else {
				cursor.after = bytes;
				cursor.inclusive = false;
				contents.push(Object {
					key: Some(encode_key(&key, encoding == "url")),
					size: row.get(1),
					e_tag: Some(ETag::parse_http_header(row.get::<_, String>(2).as_bytes()).map_err(unavailable)?),
					last_modified: Some(Timestamp::from_unix_seconds(row.get(3)).map_err(unavailable)?),
					..Default::default()
				});
			}
			count += 1;
		}
	}
	let next = if truncated {
		let bytes = serde_json::to_vec(&cursor).map_err(unavailable)?;
		let mac = service.management.keyring.sign_cursor(cursor.key_id, &bytes).map_err(unavailable)?;
		Some(format!("{}.{}", URL_SAFE_NO_PAD.encode(bytes), URL_SAFE_NO_PAD.encode(mac)))
	} else {
		None
	};
	Ok(ListObjectsV2Output {
		name: Some(input.bucket),
		prefix: Some(encode_key(&prefix, encoding == "url")),
		delimiter: input.delimiter.map(|v| encode_key(&v, encoding == "url")),
		max_keys: Some(max),
		key_count: Some(count),
		is_truncated: Some(truncated),
		next_continuation_token: next,
		continuation_token: input.continuation_token,
		start_after: input.start_after.map(|v| encode_key(&v, encoding == "url")),
		encoding_type: input.encoding_type,
		contents: Some(contents),
		common_prefixes: Some(prefixes),
		..Default::default()
	})
}
