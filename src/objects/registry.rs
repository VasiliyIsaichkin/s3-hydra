use super::{ObjectService, model::unavailable};
use crate::sources::Native;
use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};
use uuid::Uuid;
mod connection;

#[derive(Clone)]
pub struct Source {
	pub id: Uuid,
	pub projection: i64,
	pub native: Arc<Native>,
	pub config: i64,
	pub credential: i64,
}
#[derive(Default)]
pub struct Registry {
	clients: tokio::sync::Mutex<HashMap<Uuid, CachedClient>>,
	latency: std::sync::Mutex<HashMap<Uuid, u128>>,
}
type CachedClient = ((i64, i64, i64), Arc<Native>);
impl Registry {
	/// Passive header latency, recorded only for a validated successful response.
	pub fn success(&self, source: Uuid, elapsed: std::time::Duration) {
		if let Ok(mut samples) = self.latency.lock() {
			let next = elapsed.as_micros();
			samples
				.entry(source)
				.and_modify(|old| *old = old.saturating_mul(7).saturating_add(next) / 8)
				.or_insert(next);
		}
	}
	pub async fn sources(&self, service: &ObjectService, bucket: Uuid) -> s3s::S3Result<Vec<Source>> {
		self.load(service, bucket, false).await
	}
	pub async fn reads(&self, service: &ObjectService, bucket: Uuid, client_range: bool) -> s3s::S3Result<Vec<Source>> {
		self.load_inner(service, bucket, false, true, client_range, None).await
	}
	pub async fn load(&self, service: &ObjectService, bucket: Uuid, inventory: bool) -> s3s::S3Result<Vec<Source>> {
		self.load_inner(service, bucket, inventory, false, false, None).await
	}
	pub(crate) async fn inventory_source(&self, service: &ObjectService, bucket: Uuid, source: Uuid) -> s3s::S3Result<Source> {
		self.load_inner(service, bucket, true, false, false, Some(source))
			.await?
			.into_iter()
			.next()
			.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))
	}
	async fn load_inner(
		&self,
		service: &ObjectService,
		bucket: Uuid,
		inventory: bool,
		reading: bool,
		client_range: bool,
		selected: Option<Uuid>,
	) -> s3s::S3Result<Vec<Source>> {
		let pool = if inventory { &service.pools.background } else { &service.pools.foreground };
		let mut db = pool.get().await.map_err(unavailable)?;
		let projection = db.projection_generation().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
		let tx = db.transaction().await.map_err(unavailable)?;
		let row = tx.query_one("SELECT id,EXISTS(SELECT 1 FROM runtime_state WHERE installation_id=$2 AND site_id=$3 AND epoch=$4 AND NOT recovery_required AND writer_ready) FROM virtual_bucket WHERE id=$1 AND NOT deleted FOR SHARE", &[&bucket, &service.management.recovery.installation, &service.management.recovery.site, &service.management.recovery.epoch])
			.await
			.map_err(unavailable)?;
		service.management.recovery.observe(row.get(1)).map_err(unavailable)?;
		let required = tx
			.query(
				"SELECT feature,operation,required_evidence FROM required_capability WHERE bucket_id=$1",
				&[&bucket],
			)
			.await
			.map_err(unavailable)?;
		if client_range
			&& !required
				.iter()
				.any(|r| r.get::<_, String>(0) == "range_closed_open_suffix_416" && r.get::<_, String>(1) == "GetObject")
		{
			// Upgrade outside the shared transaction: concurrent first readers must
			// not deadlock while admission serializes the monotone requirement.
			drop(tx);
			drop(db);
			super::capabilities::require(service, bucket, "range_closed_open_suffix_416", "GetObject", "functional_positive_negative").await?;
			return Box::pin(self.load_inner(service, bucket, inventory, reading, client_range, selected)).await;
		}
		let rows=tx.query("SELECT s.id,s.endpoint,s.bucket_name,s.region,s.addressing_style,s.credential_id,s.config_generation,s.applied_config_generation,s.applied_credential_generation,c.generation,b.read_priority,p.epoch,p.strikes,p.max_parallel,extract(epoch FROM p.retry_at-clock_timestamp())::double precision*1000,extract(epoch FROM p.next_dispatch_at-clock_timestamp())::double precision*1000 FROM source_connection s JOIN bucket_source b ON b.source_id=s.id JOIN backend_credential c ON c.profile_id=s.credential_id JOIN key_material k ON k.id=c.key_material_id LEFT JOIN source_backpressure p ON p.source_id=s.id AND p.config_generation=s.config_generation AND p.credential_generation=c.generation WHERE b.bucket_id=$1 AND ($3::uuid IS NULL OR s.id=$3) AND b.desired_enabled AND (b.applied_state='active' OR ($2 AND b.applied_state='initializing')) AND NOT s.deleted AND NOT c.deleted AND NOT k.deleted AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at>clock_timestamp()) ORDER BY b.read_priority NULLS LAST,s.id FOR SHARE OF s,b,c,k", &[&bucket,&inventory,&selected]).await.map_err(unavailable)?;
		if !inventory
			&& tx
				.query_one(
					"SELECT count(*) FROM bucket_source WHERE bucket_id=$1 AND desired_enabled AND read_priority=0",
					&[&bucket],
				)
				.await
				.map_err(unavailable)?
				.get::<_, i64>(0)
				!= 1
		{
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		// A single batched query replaces a round trip per source and capability.
		let evidence=tx.query("SELECT e.source_id,e.feature,e.operation,e.evidence_level FROM capability_evidence e JOIN bucket_source b ON b.source_id=e.source_id JOIN source_connection s ON s.id=e.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE b.bucket_id=$1 AND b.desired_enabled AND e.state='supported' AND e.config_generation=s.config_generation AND e.credential_generation=c.generation FOR SHARE OF e",&[&bucket]).await.map_err(unavailable)?;
		let mut capabilities: HashMap<(Uuid, String, String), HashSet<String>> = HashMap::new();
		for row in evidence {
			capabilities.entry((row.get(0), row.get(1), row.get(2))).or_default().insert(row.get(3));
		}
		let mut result = Vec::new();
		let mut priorities = HashMap::new();
		for row in rows {
			let id: Uuid = row.get(0);
			let config: i64 = row.get(6);
			let generation: i64 = row.get(9);
			service.management.backpressure.observe(id, projection, config, generation, &row, 11);
			priorities.insert(id, row.get::<_, Option<i32>>(10));
			if row.get::<_, Option<i64>>(7) != Some(config) || row.get::<_, Option<i64>>(8) != Some(generation) {
				if reading {
					continue;
				}
				return Err(s3s::s3_error!(ServiceUnavailable));
			}
			let mut eligible = true;
			for requirement in &required {
				let feature: String = requirement.get(0);
				// Management settings do not grant object I/O. Known immutable reads
				// also remain usable while a versioning transition is incomplete.
				if feature == "native_policy" || (reading && matches!(feature.as_str(), "versioning_enabled" | "versioning_disabled")) {
					continue;
				}
				let operation: String = requirement.get(1);
				let levels = capabilities.get(&(id, feature, operation));
				let expected: Vec<String> = requirement.get(2);
				if expected.is_empty() || expected.iter().any(|level| !levels.is_some_and(|found| found.contains(level))) {
					if reading {
						eligible = false;
						break;
					}
					return Err(s3s::s3_error!(ServiceUnavailable));
				}
			}
			if !eligible {
				continue;
			}
			result.push(self.connection(service, &tx, &row, projection).await?);
		}
		tx.commit().await.map_err(unavailable)?;
		if result.is_empty() {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		if let Ok(samples) = self.latency.lock() {
			result.sort_by_key(|s| match priorities[&s.id] {
				Some(rank) => (0, rank as u128, s.id),
				None => (1, samples.get(&s.id).copied().unwrap_or(u128::MAX), s.id),
			});
		}
		Ok(result)
	}
}
