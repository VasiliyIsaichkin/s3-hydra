use super::unavailable;
use aws_sdk_s3::operation::list_object_versions::ListObjectVersionsOutput;
use sha2::{Digest, Sha256};
use uuid::Uuid;

type Entry<'a> = (
	Option<&'a str>,
	Option<&'a str>,
	bool,
	Option<&'a aws_sdk_s3::primitives::DateTime>,
	Option<bool>,
	Option<&'a str>,
	Option<i64>,
);

pub(crate) struct VersionPage {
	pub(crate) keys: Vec<Vec<u8>>,
	versions: Vec<String>,
	markers: Vec<bool>,
	modified: Vec<f64>,
	latest: Vec<bool>,
	etags: Vec<Option<String>>,
	sizes: Vec<i64>,
	fingerprints: Vec<Vec<u8>>,
}
impl VersionPage {
	pub fn new(list: &ListObjectVersionsOutput, previous: Option<&[u8]>, limit: usize) -> s3s::S3Result<Self> {
		if list.versions().len() + list.delete_markers().len() > limit {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		let versions: Vec<Entry<'_>> = list
			.versions()
			.iter()
			.map(|v| (v.key(), v.version_id(), false, v.last_modified(), v.is_latest(), v.e_tag(), v.size()))
			.collect();
		let markers: Vec<Entry<'_>> = list
			.delete_markers()
			.iter()
			.map(|v| (v.key(), v.version_id(), true, v.last_modified(), v.is_latest(), None, Some(0)))
			.collect();
		for group in [&versions, &markers] {
			if group.windows(2).any(|p| p[0].0 > p[1].0 || p[0].0 == p[1].0 && p[0].3 < p[1].3) {
				return Err(s3s::s3_error!(ServiceUnavailable));
			}
		}
		let mut entries = versions;
		entries.extend(markers);
		entries.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.3.cmp(&a.3)));
		let mut page = Self {
			keys: Vec::new(),
			versions: Vec::new(),
			markers: Vec::new(),
			modified: Vec::new(),
			latest: Vec::new(),
			etags: Vec::new(),
			sizes: Vec::new(),
			fingerprints: Vec::new(),
		};
		let mut seen = std::collections::HashMap::new();
		for (key, version, marker, modified, latest, etag, size) in entries {
			let key = key
				.filter(|k| !k.is_empty() && k.len() <= 1024)
				.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
			if previous.is_some_and(|p| key.as_bytes() < p) {
				return Err(s3s::s3_error!(ServiceUnavailable));
			}
			let version = version
				.filter(|v| !v.is_empty() && v.len() <= 1024)
				.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
			let modified = modified.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.as_secs_f64();
			let size = size.filter(|n| *n >= 0).ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
			if !marker && etag.is_none_or(|e| e.is_empty() || e.len() > 1024) {
				return Err(s3s::s3_error!(ServiceUnavailable));
			}
			let fingerprint = Sha256::digest(serde_json::to_vec(&(version, marker, etag, modified, size)).map_err(unavailable)?).to_vec();
			if let Some(old) = seen.insert((key, version), fingerprint.clone()) {
				if old != fingerprint {
					return Err(s3s::s3_error!(ServiceUnavailable));
				}
				continue;
			}
			page.keys.push(key.as_bytes().to_vec());
			page.versions.push(version.into());
			page.markers.push(marker);
			page.modified.push(modified);
			page.latest.push(latest.unwrap_or(false));
			page.etags.push(etag.map(str::to_owned));
			page.sizes.push(size);
			page.fingerprints.push(fingerprint);
		}
		Ok(page)
	}
	pub async fn remember(&self, tx: &deadpool_postgres::Transaction<'_>, source: Uuid, epoch: i64, scan: Uuid, baseline: bool) -> s3s::S3Result<()> {
		if self.keys.is_empty() {
			return Ok(());
		}
		tx.execute("INSERT INTO observed_object(source_id,key_bytes,native_version_id,observation_generation,observed_from,observed_until,origin_time_kind,native_etag,native_mtime,bytes_count,fingerprint,candidate_id,candidate_state,delete_marker,native_latest) SELECT $1,k,v,$2,clock_timestamp(),clock_timestamp(),'native',e,to_timestamp(m),n,f,$3,CASE WHEN $4 THEN 'baseline' ELSE 'pending' END,d,l FROM unnest($5::bytea[],$6::text[],$7::boolean[],$8::double precision[],$9::boolean[],$10::text[],$11::bigint[],$12::bytea[]) AS x(k,v,d,m,l,e,n,f) LEFT JOIN observed_object old ON old.source_id=$1 AND old.key_bytes=k AND old.native_version_id=v AND old.observation_generation=$2 WHERE old.id IS NULL OR old.fingerprint IS DISTINCT FROM f OR NOT old.present ON CONFLICT(source_id,key_bytes,native_version_id,observation_generation) DO UPDATE SET verification_kind='change',present=true,candidate_state=excluded.candidate_state,candidate_id=excluded.candidate_id,native_etag=excluded.native_etag,native_mtime=excluded.native_mtime,bytes_count=excluded.bytes_count,fingerprint=excluded.fingerprint,delete_marker=excluded.delete_marker,native_latest=excluded.native_latest,next_verify_at=clock_timestamp(),verify_attempts=0 WHERE observed_object.fingerprint IS DISTINCT FROM excluded.fingerprint OR NOT observed_object.present",&[&source,&epoch,&scan,&baseline,&self.keys,&self.versions,&self.markers,&self.modified,&self.latest,&self.etags,&self.sizes,&self.fingerprints]).await.map_err(unavailable)?;
		Ok(())
	}
}
