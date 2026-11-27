use super::{Error, Native, Result};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
pub async fn metadata(native: &Native) -> Result<Value> {
	let mut token = None;
	let mut records = vec![];
	for _ in 0..100 {
		let page = native
			.client
			.list_objects_v2()
			.bucket(&native.descriptor.bucket)
			.set_continuation_token(token)
			.max_keys(1000)
			.send()
			.await
			.map_err(|e| Error::native(e.code()))?;
		for o in page.contents() {
			records.push(json!([o.key(), o.size(), o.e_tag(), o.last_modified().map(|d| d.to_string())]).to_string());
		}
		if page.is_truncated() != Some(true) {
			records.sort();
			let digest = Sha256::digest(records.join("\n").as_bytes())
				.iter()
				.map(|b| format!("{b:02x}"))
				.collect::<String>();
			return Ok(json!({"count":records.len(),"metadataSha256":digest,"scope":"ListObjectsV2 key/size/etag/lastModified; no object contents read"}));
		}
		token = page.next_continuation_token;
		if token.is_none() {
			return Err(Error::local("ListCursorMissing"));
		}
	}
	Err(Error::local("SnapshotBudgetExceeded"))
}
