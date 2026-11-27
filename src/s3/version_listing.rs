use super::listing::{encode_key, successor};
use crate::objects::{ObjectService, model::unavailable};
use s3s::{S3Result, dto::*};
use uuid::Uuid;

pub async fn list(service: &ObjectService, bucket: Uuid, input: ListObjectVersionsInput) -> S3Result<ListObjectVersionsOutput> {
	let mode = crate::objects::version_mode::resolve(service, bucket).await?;
	if mode != crate::objects::version_mode::Mode::Never {
		crate::objects::versions::require_history(service, bucket).await?;
	}
	let max = input.max_keys.unwrap_or(1000);
	if !(0..=1000).contains(&max) || input.version_id_marker.is_some() && input.key_marker.is_none() {
		return Err(s3s::s3_error!(InvalidArgument));
	}
	let encoded = match input.encoding_type.as_ref().map(|v| v.as_str()) {
		None => false,
		Some("url") => true,
		_ => return Err(s3s::s3_error!(InvalidArgument)),
	};
	let prefix = input.prefix.clone().unwrap_or_default();
	let delimiter = input.delimiter.clone().unwrap_or_default();
	let mut after = input.key_marker.clone().unwrap_or_else(|| prefix.clone()).into_bytes();
	let mut inclusive = input.key_marker.is_none();
	let db = service.pools.foreground.get().await.map_err(unavailable)?;
	let complete: bool = db
		.query_one("SELECT inventory_complete FROM virtual_bucket WHERE id=$1", &[&bucket])
		.await
		.map_err(unavailable)?
		.get(0);
	if !complete {
		return Err(s3s::s3_error!(ServiceUnavailable));
	}
	let mut position: Option<(i64, Uuid)> = None;
	if let Some(marker) = &input.version_id_marker {
		let row=db.query_opt(
				"SELECT COALESCE(v.history_order,r.logical_order),r.id FROM object_version v JOIN object_revision r ON r.id=v.revision_id WHERE v.bucket_id=$1 AND v.key_bytes=$2 AND v.wire_version_id=$3 AND v.removed_at IS NULL",
				&[&bucket, &after, &marker],
			)
			.await
			.map_err(unavailable)?
			.ok_or_else(|| s3s::s3_error!(InvalidArgument))?;
		position = Some((row.get(0), row.get(1)));
	}
	let upper = successor(prefix.as_bytes());
	let mut output = ListObjectVersionsOutput {
		name: Some(input.bucket),
		prefix: Some(encode_key(&prefix, encoded)),
		delimiter: input.delimiter.map(|v| encode_key(&v, encoded)),
		key_marker: input.key_marker.as_deref().map(|v| encode_key(v, encoded)),
		version_id_marker: input.version_id_marker.clone(),
		max_keys: Some(max),
		encoding_type: input.encoding_type,
		versions: Some(Vec::new()),
		delete_markers: Some(Vec::new()),
		common_prefixes: Some(Vec::new()),
		is_truncated: Some(false),
		..Default::default()
	};
	let mut count = 0;
	let mut last: Option<(String, Option<String>)> = None;
	'pages: loop {
		if max == 0 {
			break;
		}
		let rows = crate::state::versions::page(&**db, bucket, &after, inclusive, position, prefix.as_bytes(), upper.clone())
			.await
			.map_err(unavailable)?;
		if rows.is_empty() {
			break;
		}
		for row in rows {
			let bytes: Vec<u8> = row.get(0);
			if bytes < after
				|| bytes == after
					&& !inclusive && position
					.is_none_or(|(order, id)| row.get::<_, i64>(1) > order || row.get::<_, i64>(1) == order && row.get::<_, Uuid>(8) <= id)
			{
				continue;
			}
			let key = String::from_utf8(bytes.clone()).map_err(unavailable)?;
			let common = (!delimiter.is_empty())
				.then(|| {
					key[prefix.len()..]
						.find(&delimiter)
						.map(|at| key[..prefix.len() + at + delimiter.len()].to_owned())
				})
				.flatten();
			if let Some(common) = common {
				after = successor(common.as_bytes()).ok_or_else(|| s3s::s3_error!(InvalidArgument))?;
				inclusive = true;
				position = None;
				if input.key_marker.as_ref().is_some_and(|marker| common.as_bytes() <= marker.as_bytes()) {
					continue;
				}
				if count == max {
					output.is_truncated = Some(true);
					break 'pages;
				}
				output.common_prefixes.as_mut().expect("initialized").push(CommonPrefix {
					prefix: Some(encode_key(&common, encoded)),
				});
				last = Some((common, None));
			} else {
				if count == max {
					output.is_truncated = Some(true);
					break 'pages;
				}
				let version: String = row.get(2);
				after = bytes;
				inclusive = false;
				position = Some((row.get(1), row.get(8)));
				if row.get::<_, String>(7) == "delete" {
					output.delete_markers.as_mut().expect("initialized").push(DeleteMarkerEntry {
						key: Some(encode_key(&key, encoded)),
						version_id: Some(version.clone()),
						is_latest: row.get(6),
						last_modified: Some(Timestamp::from_unix_seconds(row.get(5)).map_err(unavailable)?),
						..Default::default()
					});
				} else {
					output.versions.as_mut().expect("initialized").push(ObjectVersion {
						key: Some(encode_key(&key, encoded)),
						version_id: Some(version.clone()),
						size: row.get(3),
						is_latest: row.get(6),
						e_tag: Some(ETag::parse_http_header(row.get::<_, String>(4).as_bytes()).map_err(unavailable)?),
						last_modified: Some(Timestamp::from_unix_seconds(row.get(5)).map_err(unavailable)?),
						..Default::default()
					});
				}
				last = Some((key, Some(version)));
			}
			count += 1;
		}
	}
	if output.is_truncated == Some(true)
		&& let Some((key, version)) = last
	{
		output.next_key_marker = Some(encode_key(&key, encoded));
		output.next_version_id_marker = version;
	}
	Ok(output)
}
