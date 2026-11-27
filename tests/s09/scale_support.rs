use super::{control::control, support::Fixture, versioned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;
use uuid::Uuid;

pub async fn profile(build: &str, list: u32) {
	super::support::lifecycle::control("stop").await;
	assert_eq!(control("configure-runtime", json!({"build":build,"listPerSecond":list})).await, 200);
	super::support::lifecycle::control("restart").await;
}

pub async fn seed(f: &Fixture, bucket: Uuid, sources: &[(Uuid, s3_hydra::sources::Native); 2], count: usize) {
	assert!([1000, 1000000].contains(&count));
	let sql = include_str!("scale_seed.sql")
		.replace("@COUNT@", &count.to_string())
		.replace("@BUCKET@", &bucket.to_string())
		.replace("@SITE@", &f.config.config.site_id.to_string())
		.replace("@SOURCE_A@", &sources[0].0.to_string())
		.replace("@SOURCE_B@", &sources[1].0.to_string());
	let db = f.owner.get().await.unwrap();
	// Fixture population is bulk test preparation, not a runtime transaction.
	db.batch_execute("SET statement_timeout='600s'").await.unwrap();
	let result = db.batch_execute(&sql).await;
	db.batch_execute("RESET statement_timeout").await.unwrap();
	result.unwrap();
}

pub async fn signature(f: &Fixture, source: Uuid) -> String {
	let mut after: Option<Vec<u8>> = None;
	let mut hash = Sha256::new();
	loop {
		let rows=f.owner.get().await.unwrap().query("SELECT key_bytes,id,xmin::text,ctid::text,xmax::text,fingerprint,candidate_state FROM observed_object WHERE source_id=$1 AND ($2::bytea IS NULL OR key_bytes>$2) ORDER BY key_bytes LIMIT 1000", &[&source,&after]).await.unwrap();
		for row in &rows {
			let record = (
				row.get::<_, Vec<u8>>(0),
				row.get::<_, Uuid>(1),
				row.get::<_, String>(2),
				row.get::<_, String>(3),
				row.get::<_, String>(4),
				row.get::<_, Option<Vec<u8>>>(5),
				row.get::<_, String>(6),
			);
			hash.update(serde_json::to_vec(&record).unwrap());
		}
		if rows.len() < 1000 {
			break;
		}
		after = rows.last().map(|r| r.get(0));
	}
	use std::fmt::Write;
	let mut digest = String::with_capacity(64);
	for byte in hash.finalize() {
		write!(digest, "{byte:02x}").unwrap();
	}
	digest
}

pub async fn reconcile(f: &Fixture, bucket: Uuid, source: Uuid, budget: Duration) -> Value {
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources/{source}");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	let operation = f
		.call("POST", &format!("{path}/reconcile"), json!({}), &admin, old.body["revision"].as_str(), None)
		.await;
	assert_eq!(operation.status, 202, "{}", operation.raw);
	let id = Uuid::parse_str(operation.body["id"].as_str().unwrap()).unwrap();
	tokio::time::timeout(budget, async {
		loop {
			let status = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT state FROM source_operation WHERE id=$1", &[&id])
				.await
				.unwrap()
				.get::<_, String>(0);
			if status != "running" {
				assert_eq!(status, "succeeded");
				break;
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	})
	.await
	.expect("scale scan has its own case budget, not a larger SDK timeout");
	f.call("GET", &path, Value::Null, &admin, None, None).await.body
}

pub fn save(name: &str, result: &Value) {
	let path = std::path::PathBuf::from(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap());
	let manifest: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
	let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
		.join(".local/results")
		.join(manifest["runId"].as_str().unwrap());
	let path = root.join(name);
	if path.exists() {
		std::fs::copy(&path, root.join(format!("{}-history-{}.json", name.trim_end_matches(".json"), Uuid::new_v4()))).unwrap();
	}
	std::fs::write(path, serde_json::to_vec_pretty(result).unwrap()).unwrap();
}

pub async fn pg(f: &Fixture) -> Value {
	let r = f
		.owner
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT pg_current_wal_lsn()::text,(SELECT COALESCE(sum(calls),0)::text FROM public.pg_stat_statements),pg_database_size(current_database())::text",
			&[],
		)
		.await
		.unwrap();
	json!({"walLsn":r.get::<_,String>(0),"statementCalls":r.get::<_,String>(1),"databaseBytes":r.get::<_,String>(2)})
}

pub fn resources() -> Value {
	let path = std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap();
	let manifest: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
	let output = std::process::Command::new("bun")
		.args(["tools/lab/p09-resources.ts", manifest["runId"].as_str().unwrap()])
		.current_dir(env!("CARGO_MANIFEST_DIR"))
		.output()
		.unwrap();
	assert!(output.status.success(), "resource oracle failed");
	let value: Value = serde_json::from_slice(&output.stdout).unwrap();
	assert_eq!(value["complete"], true);
	value
}

pub async fn catalogue(count: usize) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let (source, native) = &sources[0];
	seed(&f, bucket, &sources, count).await;
	let before = signature(&f, *source).await;
	assert_eq!(
		control(
			"metadata-fixture",
			json!({"route":"A","metadata":{"bucket":native.descriptor.bucket,"count":count}})
		)
		.await,
		200
	);
	profile("release", 1000).await;
	let pg_before = pg(&f).await;
	let resource_before = resources();
	let started = std::time::Instant::now();
	let binding = reconcile(&f, bucket, *source, Duration::from_secs(600)).await;
	let after = signature(&f, *source).await;
	assert_eq!(after, before, "complete unchanged walk must not modify any observation tuple, including xmax");
	let first_seconds = started.elapsed().as_secs_f64();
	profile("release", 1000).await;
	let repeated = reconcile(&f, bucket, *source, Duration::from_secs(600)).await;
	assert_eq!(
		signature(&f, *source).await,
		before,
		"restart must retain the baseline and unchanged physical tuples"
	);
	let db = f.owner.get().await.unwrap();
	// This independent bulk oracle scans several million test rows, outside runtime.
	db.batch_execute("SET statement_timeout='600s'").await.unwrap();
	let rows=db.query_one("SELECT (SELECT count(*) FROM object_head WHERE bucket_id=$1),(SELECT count(*) FROM object_revision WHERE bucket_id=$1),(SELECT count(*) FROM operation WHERE bucket_id=$1),(SELECT count(*) FROM object_version WHERE bucket_id=$1),(SELECT count(*) FROM replica_state p JOIN object_revision r ON r.id=p.revision_id WHERE r.bucket_id=$1),(SELECT count(*) FROM observed_object WHERE source_id=$2),(SELECT count(*) FROM observed_object WHERE source_id=$2 AND candidate_state='pending')", &[&bucket,source]).await;
	db.batch_execute("RESET statement_timeout").await.unwrap();
	let rows = rows.unwrap();
	drop(db);
	let counts: Vec<i64> = (0..7).map(|i| rows.get(i)).collect();
	assert_eq!(
		counts,
		vec![count as i64, count as i64, count as i64, count as i64, 2 * count as i64, count as i64, 0]
	);
	let result = json!({"count":count,"scope":"synthetic full PostgreSQL metadata catalogue and actual Hydra LIST pipeline; payloads not present in native S3","counts":counts,"signatureBefore":before,"signatureAfter":after,"binding":binding,"repeatedAfterRestart":repeated,"firstWalkSeconds":first_seconds,"elapsedSeconds":started.elapsed().as_secs_f64(),"pgBefore":pg_before,"pgAfter":pg(&f).await,"resourceBefore":resource_before,"resourceAfter":resources(),"burstListPerSecond":1000,"productionSlo":false});
	save(&format!("p09-scale-pg-{count}.json"), &result);
	assert_eq!(control("metadata-fixture", json!({"route":"A","metadata":null})).await, 200);
	versioned::cleanup(&sources).await;
	f.stop().await;
}
