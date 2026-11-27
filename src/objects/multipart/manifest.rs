use super::super::checksum::{Contract, Fields, Kind, Value};
use super::{
	super::{
		ObjectService,
		model::{Properties, unavailable},
		registry::Source,
	},
	state,
};
use md5::Md5;
use s3s::{S3Request, S3Result, dto::*};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize)]
pub struct Part {
	pub number: i32,
	pub generation: i64,
	pub size: i64,
	pub etag: String,
	pub md5: Vec<u8>,
	pub sha256: Vec<u8>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checksum: Option<Value>,
}
pub struct Manifest {
	pub upload: Uuid,
	pub session_generation: i64,
	pub revision: i64,
	pub digest: Vec<u8>,
	pub properties: Properties,
	pub parts: Vec<Part>,
	pub anchors: Vec<Uuid>,
	pub operation: Option<Uuid>,
	pub checksum: Option<Value>,
}
impl Manifest {
	pub fn size(&self) -> i64 {
		self.parts.iter().map(|p| p.size).sum()
	}
	pub fn etag(&self) -> String {
		let mut md5 = Md5::new();
		for part in &self.parts {
			md5.update(&part.md5);
		}
		let hex = md5.finalize().iter().map(|b| format!("{b:02x}")).collect::<String>();
		format!("\"{hex}-{}\"", self.parts.len())
	}
}

pub async fn load(service: &ObjectService, req: &S3Request<CompleteMultipartUploadInput>, bucket: Uuid) -> S3Result<Manifest> {
	let auth = state::authorization(req)?;
	let mut db = service.pools.foreground.get().await.map_err(unavailable)?;
	let tx = db.transaction().await.map_err(unavailable)?;
	let session = state::lock(&tx, &auth, bucket, &req.input.key, &req.input.upload_id, "multipart_write").await?;
	if session.closed {
		return Err(s3s::s3_error!(OperationAborted, "MultipartHandoffInProgress"));
	}
	if matches!(session.state.as_str(), "aborted" | "aborting" | "creating") {
		return Err(s3s::s3_error!(NoSuchUpload));
	}
	let requested = req
		.input
		.multipart_upload
		.as_ref()
		.and_then(|v| v.parts.as_ref())
		.filter(|v| !v.is_empty() && v.len() <= 10000)
		.ok_or_else(|| s3s::s3_error!(InvalidRequest))?;
	let rows = tx
		.query(
			"SELECT part_number,generation,size,logical_etag,md5,sha256,checksum FROM multipart_part WHERE upload_id=$1 AND current ORDER BY part_number",
			&[&session.id],
		)
		.await
		.map_err(unavailable)?;
	let mut parts = Vec::with_capacity(requested.len());
	let mut previous = 0;
	for item in requested {
		let number = item.part_number.ok_or_else(|| s3s::s3_error!(InvalidPart))?;
		if !(1..=10000).contains(&number) {
			return Err(s3s::s3_error!(InvalidPart));
		}
		if number <= previous {
			return Err(s3s::s3_error!(InvalidPartOrder));
		}
		previous = number;
	}
	for (index, item) in requested.iter().enumerate() {
		let number = item.part_number.ok_or_else(|| s3s::s3_error!(InvalidPart))?;
		let row = rows.iter().find(|r| r.get::<_, i32>(0) == number).ok_or_else(|| s3s::s3_error!(InvalidPart))?;
		let etag: String = row.get(3);
		if item.e_tag.as_ref().is_none_or(|e| e.as_strong() != Some(etag.trim_matches('"'))) {
			return Err(s3s::s3_error!(InvalidPart));
		}
		let size: i64 = row.get(2);
		if index + 1 < requested.len() && size < 5 * 1024 * 1024 {
			return Err(s3s::s3_error!(EntityTooSmall));
		}
		parts.push(Part {
			number,
			generation: row.get(1),
			size,
			etag,
			md5: row.get(4),
			sha256: row.get(5),
			checksum: row
				.get::<_, Option<serde_json::Value>>(6)
				.map(serde_json::from_value)
				.transpose()
				.map_err(unavailable)?,
		});
	}
	let row=tx.query_one("SELECT metadata,anchor_sources,acknowledged_manifest_revision,completion_manifest_digest,completion_operation_id,completion_contract_version FROM multipart_upload WHERE logical_upload_id=$1",&[&session.id]).await.map_err(unavailable)?;
	let material = if row.get::<_, i32>(5) == 1 {
		serde_json::to_vec(&parts).map_err(unavailable)?
	} else {
		serde_json::to_vec(&serde_json::json!({"version":2,"parts":parts,"contract":session.checksum,
			"partChecksums":requested.iter().map(|p|p.values().map(|(a,v)|(a.name(),v.map(str::to_owned)))).collect::<Vec<_>>(),
			"checksums":req.input.values().map(|(a,v)|(a.name(),v.map(str::to_owned))),
			"type":req.input.checksum_type.as_ref().map(|t|t.as_str()),"size":req.input.mpu_object_size,
			"ifMatch":format!("{:?}",req.input.if_match),"ifNoneMatch":format!("{:?}",req.input.if_none_match)}))
		.map_err(unavailable)?
	};
	let digest = Sha256::digest(&material).to_vec();
	if row.get::<_, Option<Vec<u8>>>(3).is_some_and(|v| v != digest) {
		return Err(s3s::s3_error!(OperationAborted));
	}
	let checksum = validate_checksum(session.checksum.as_ref(), &parts, requested, &req.input)?;
	let mut anchors = Vec::new();
	for candidate in tx
		.query(
			"SELECT source_id,native_part_etags FROM multipart_source WHERE upload_id=$1 AND state='open' AND native_upload_id IS NOT NULL",
			&[&session.id],
		)
		.await
		.map_err(unavailable)?
	{
		let mappings: serde_json::Value = candidate.get(1);
		if parts
			.iter()
			.all(|p| mappings[p.number.to_string()]["generation"] == p.generation && mappings[p.number.to_string()]["size"] == p.size)
		{
			anchors.push(candidate.get(0));
		}
	}
	Ok(Manifest {
		upload: session.id,
		session_generation: session.generation,
		revision: row.get(2),
		digest,
		properties: serde_json::from_value(row.get(0)).map_err(unavailable)?,
		parts,
		anchors,
		operation: row.get(4),
		checksum,
	})
}

fn validate_checksum(
	contract: Option<&Contract>,
	parts: &[Part],
	requested: &[CompletedPart],
	input: &CompleteMultipartUploadInput,
) -> S3Result<Option<Value>> {
	let Some(contract) = contract else {
		if input.checksum_type.is_some()
			|| input.values().iter().any(|(_, v)| v.is_some())
			|| requested.iter().any(|p| p.values().iter().any(|(_, v)| v.is_some()))
		{
			return Err(s3s::s3_error!(InvalidRequest));
		}
		return Ok(None);
	};
	if input.checksum_type.as_ref().is_some_and(|t| t.as_str() != contract.kind.wire()) {
		return Err(s3s::s3_error!(InvalidRequest));
	}
	let mut sums = Vec::new();
	for (index, (part, request)) in parts.iter().zip(requested).enumerate() {
		if part.number != index as i32 + 1 {
			return Err(s3s::s3_error!(InvalidPartOrder));
		}
		let stored = part
			.checksum
			.as_ref()
			.filter(|v| v.contract == *contract)
			.ok_or_else(|| s3s::s3_error!(InvalidPart))?;
		let wanted = request.selected(contract.algorithm)?;
		if contract.kind == Kind::Composite && wanted.is_none() {
			return Err(s3s::s3_error!(InvalidPart));
		}
		if wanted.as_ref().is_some_and(|v| *v != stored.value) {
			return Err(s3s::s3_error!(BadDigest));
		}
		sums.push((stored.value.clone(), part.size));
	}
	let actual = contract.finish(&sums)?;
	for (algorithm, value) in input.values() {
		if let Some(value) = value {
			if algorithm != contract.algorithm {
				return Err(s3s::s3_error!(InvalidRequest));
			}
			if contract.kind == Kind::FullObject {
				algorithm.decode(value)?;
			} else {
				let (digest, n) = value.rsplit_once('-').ok_or_else(|| s3s::s3_error!(InvalidRequest))?;
				algorithm.decode(digest)?;
				if n.parse::<usize>().ok() != Some(parts.len()) {
					return Err(s3s::s3_error!(InvalidRequest));
				}
			}
			if value != actual.value {
				return Err(s3s::s3_error!(BadDigest));
			}
		}
	}
	Ok(Some(actual))
}

// The PG anchor is a hint until the exact native MPU and all selected parts
// have been checked. No GET or cross-upload copy can recover unfinished parts.
pub async fn native_parts(
	service: &ObjectService,
	manifest: &Manifest,
	source: &Source,
	key: &str,
) -> S3Result<(String, Vec<aws_sdk_s3::types::CompletedPart>)> {
	let (upload, wanted) = mapped_parts(service, manifest, source, key).await?;
	let mut found = std::collections::BTreeMap::new();
	let mut marker = None;
	loop {
		let page = source
			.native
			.client
			.list_parts()
			.bucket(&source.native.descriptor.bucket)
			.key(key)
			.upload_id(&upload)
			.set_part_number_marker(marker.clone())
			.max_parts(1000)
			.send()
			.await
			.map_err(unavailable)?;
		for p in page.parts() {
			let number = p.part_number().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
			if found.insert(number, (p.size(), p.e_tag().map(str::to_owned))).is_some() || found.len() > 10000 {
				return Err(s3s::s3_error!(ServiceUnavailable));
			}
		}
		if !page.is_truncated().unwrap_or(false) {
			break;
		}
		let next = page.next_part_number_marker().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
		let number = next.parse::<i32>().map_err(unavailable)?;
		if !(1..=10000).contains(&number) || marker.as_ref().is_some_and(|m: &String| number <= m.parse::<i32>().unwrap_or(10000)) {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		marker = Some(next.to_owned());
	}
	for (part, native) in manifest.parts.iter().zip(&wanted) {
		if found.get(&part.number) != Some(&(Some(part.size), native.e_tag().map(str::to_owned))) {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
	}
	Ok((upload, wanted))
}

pub async fn mapped_parts(
	service: &ObjectService,
	manifest: &Manifest,
	source: &Source,
	_key: &str,
) -> S3Result<(String, Vec<aws_sdk_s3::types::CompletedPart>)> {
	let row = service
		.pools
		.foreground
		.get()
		.await
		.map_err(unavailable)?
		.query_opt(
			"SELECT native_upload_id,native_part_etags FROM multipart_source WHERE upload_id=$1 AND source_id=$2 AND state='open' ORDER BY generation DESC LIMIT 1",
			&[&manifest.upload, &source.id],
		)
		.await
		.map_err(unavailable)?
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
	let upload: String = row.get(0);
	let mappings: serde_json::Value = row.get(1);
	let mut wanted = Vec::with_capacity(manifest.parts.len());
	for part in &manifest.parts {
		let map = &mappings[part.number.to_string()];
		if map["generation"] != part.generation || map["size"] != part.size || map["sha256"] != serde_json::json!(part.sha256) {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		wanted.push((part, map["etag"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.to_owned()));
	}
	let mut parts = Vec::with_capacity(wanted.len());
	for (p, etag) in wanted {
		parts.push(
			super::super::checksum_native::part(
				aws_sdk_s3::types::CompletedPart::builder().part_number(p.number).e_tag(etag),
				p.checksum.as_ref(),
			)
			.build(),
		);
	}
	Ok((upload, parts))
}
