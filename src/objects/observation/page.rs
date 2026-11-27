use super::unavailable;
use aws_sdk_s3::types::Object;
use deadpool_postgres::Transaction;
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// Exactly one bounded ordered native page; no whole-bucket tree or seen-at rewrite.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Page {
	pub(crate) keys: Vec<Vec<u8>>,
	etags: Vec<String>,
	mtimes: Vec<f64>,
	sizes: Vec<i64>,
	fingerprints: Vec<Vec<u8>>,
}
impl Page {
	pub fn new(objects: &[Object], previous: Option<&[u8]>, limit: usize) -> s3s::S3Result<Self> {
		if objects.len() > limit {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		let mut page = Self {
			keys: Vec::new(),
			etags: Vec::new(),
			mtimes: Vec::new(),
			sizes: Vec::new(),
			fingerprints: Vec::new(),
		};
		let mut previous = previous.map(<[u8]>::to_vec);
		for object in objects {
			let key = object
				.key()
				.filter(|s| !s.is_empty() && s.len() <= 1024)
				.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?
				.as_bytes()
				.to_vec();
			if previous.as_ref().is_some_and(|p| key < *p) {
				return Err(s3s::s3_error!(ServiceUnavailable));
			}
			let size = object.size().filter(|s| *s >= 0).ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
			let mtime = object.last_modified().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?.as_secs_f64();
			let etag = object
				.e_tag()
				.filter(|s| s.len() <= 1024)
				.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?
				.to_owned();
			let fingerprint = Sha256::digest(serde_json::to_vec(&(&key, &etag, mtime, size)).map_err(unavailable)?).to_vec();
			if page.keys.last() == Some(&key) {
				if page.fingerprints.last() != Some(&fingerprint) {
					return Err(s3s::s3_error!(ServiceUnavailable));
				}
				continue;
			}
			previous = Some(key.clone());
			page.keys.push(key);
			page.etags.push(etag);
			page.mtimes.push(mtime);
			page.sizes.push(size);
			page.fingerprints.push(fingerprint);
		}
		Ok(page)
	}
	pub async fn remember(&self, tx: &Transaction<'_>, source: Uuid, epoch: i64, scan: Uuid, candidate: bool) -> s3s::S3Result<()> {
		if self.keys.is_empty() {
			return Ok(());
		}
		tx.execute("INSERT INTO observed_object(source_id,key_bytes,observation_generation,observed_from,observed_until,origin_time_kind,native_etag,native_mtime,bytes_count,fingerprint,candidate_id,candidate_state) SELECT $1,k,$2,clock_timestamp(),clock_timestamp(),'native',e,to_timestamp(m),n,f,CASE WHEN $3 THEN $4::uuid ELSE NULL END,CASE WHEN $3 THEN 'pending' ELSE 'baseline' END FROM unnest($5::bytea[],$6::text[],$7::double precision[],$8::bigint[],$9::bytea[]) AS x(k,e,m,n,f) LEFT JOIN observed_object old ON old.source_id=$1 AND old.key_bytes=k AND old.native_version_id IS NULL AND old.observation_generation=$2 WHERE old.id IS NULL OR old.fingerprint IS DISTINCT FROM f OR NOT old.present ON CONFLICT(source_id,key_bytes,native_version_id,observation_generation) DO UPDATE SET native_etag=excluded.native_etag,native_mtime=excluded.native_mtime,bytes_count=excluded.bytes_count,fingerprint=excluded.fingerprint,present=true,observed_from=excluded.observed_from,observed_until=excluded.observed_until,candidate_id=excluded.candidate_id,candidate_state=excluded.candidate_state,next_verify_at=clock_timestamp(),verify_attempts=0 WHERE observed_object.fingerprint IS DISTINCT FROM excluded.fingerprint OR NOT observed_object.present",&[&source,&epoch,&candidate,&scan,&self.keys,&self.etags,&self.mtimes,&self.sizes,&self.fingerprints]).await.map_err(unavailable)?;
		Ok(())
	}
}
