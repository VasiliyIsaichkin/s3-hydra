//! Diagnostic A/A control. Both labelled groups have observation deferred.
//! Its ratios never satisfy or replace the canonical foreground/background gate.
use super::{
	control::{control, control_json},
	data, photos, scale_support,
	support::Fixture,
	versioned,
};
use serde_json::{Value, json};
use std::time::Duration;

async fn pg(f: &Fixture) -> Value {
	let row = f
		.owner
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT (SELECT to_jsonb(c) FROM pg_stat_checkpointer c),(SELECT to_jsonb(b) FROM pg_stat_bgwriter b),(SELECT to_jsonb(w) FROM pg_stat_wal w)",
			&[],
		)
		.await
		.unwrap();
	json!({"checkpointer":row.get::<_,Value>(0),"bgwriter":row.get::<_,Value>(1),"wal":row.get::<_,Value>(2)})
}

fn median(mut values: Vec<f64>) -> f64 {
	values.sort_by(f64::total_cmp);
	values[values.len() / 2]
}

pub async fn run() {
	run_windows(false).await;
}

pub async fn run_balanced() {
	run_windows(true).await;
}

async fn run_windows(observe: bool) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	data::lb_client(&f, &keys, bucket)
		.put_object()
		.bucket(bucket.to_string())
		.key("t09-photo-1048576")
		.content_type("image/jpeg")
		.body(vec![37u8; 1048576].into())
		.send()
		.await
		.unwrap();
	versioned::settled_within(&f, bucket, Duration::from_secs(30)).await;
	let background_bucket = f.bucket().await;
	let background_sources = versioned::unversioned_sources(&f, background_bucket).await;
	if observe {
		super::support::lifecycle::control("stop").await;
		let admin = f.login().await;
		let path = format!("/buckets/{background_bucket}/sources/{}", background_sources[0].0);
		for enabled in [false, true] {
			let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
			f.expect("PATCH", &path, json!({"observeExternal":enabled}), &admin, old.body["revision"].as_str(), 200)
				.await;
		}
		assert_eq!(
			control(
				"metadata-fixture",
				json!({"route":"A","metadata":{"bucket":background_sources[0].1.descriptor.bucket,"count":30000000}})
			)
			.await,
			200
		);
	}
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let prefix = if observe { "p09-photos-balanced-control" } else { "p09-photos-idle-control" };
	let mut rows = Vec::new();
	let order = if observe {
		vec![false, true, true, false, true, false, false, true]
	} else {
		vec![false, true, true, false, false, true]
	};
	for (position, group_b) in order.into_iter().enumerate() {
		let background = group_b && observe;
		photos::schedule(&f, background_sources[0].0, background).await;
		let a = control_json("stats", json!({"route":"A"})).await;
		let b = control_json("stats", json!({"route":"B"})).await;
		let before = pg(&f).await;
		let result = photos::client(json!({"runId":manifest["runId"],"endpoint":format!("https://localhost:{}",manifest["ports"]["s3Lb"].as_u64().unwrap()),"bucket":bucket,"key":"t09-photo-1048576","access":keys["sensitive"]["accessKeyId"],"secret":keys["sensitive"]["secretAccessKey"],"size":1048576,"byte":37,"concurrency":32})).await;
		let after_a = control_json("stats", json!({"route":"A"})).await;
		let after_b = control_json("stats", json!({"route":"B"})).await;
		assert_eq!(b["operations"]["get"], after_b["operations"]["get"]);
		let pages = after_a["controlledMetadataResponses"].as_u64().unwrap() - a["controlledMetadataResponses"].as_u64().unwrap();
		if background {
			assert!(pages >= 3);
			assert!(result["backgroundWave"]["pages"].as_u64().unwrap() > 0 || result["backgroundWave"]["yielded"] == true);
		} else {
			assert_eq!(pages, 0);
			assert_eq!(result["backgroundWave"]["pages"], 0);
			assert_eq!(result["backgroundWave"]["before"]["observerWaiters"], 0);
			assert_eq!(result["backgroundWave"]["after"]["observerWaiters"], 0);
			assert_eq!(result["backgroundWave"]["deferred"], 0);
		}
		rows.push(json!({"position":position,"group":if group_b {"B"}else{"A"},"background":background,"pgScope":"whole client including warmup/resource collection, not exact measurement","pgBefore":before,"pgAfter":pg(&f).await,"result":result}));
		scale_support::save(&format!("{prefix}-progress.json"), &json!({"rows":rows}));
	}
	assert_eq!(rows.len(), if observe { 8 } else { 6 });
	let values = |group: &str, metric: &str| {
		rows.iter()
			.filter(|r| r["group"] == group)
			.map(|r| {
				if metric == "p95" {
					r["result"]["measurements"]["ttfbMs"]["p95"].as_f64().unwrap()
				} else {
					r["result"]["measurements"]["bytesPerSecond"].as_f64().unwrap()
				}
			})
			.collect::<Vec<_>>()
	};
	let throughput = median(values("B", "throughput")) / median(values("A", "throughput"));
	let p95 = median(values("B", "p95")) / median(values("A", "p95"));
	scale_support::save(
		&format!("{prefix}.json"),
		&json!({"kind":if observe {"ABBA-BAAB-observer-diagnostic"} else {"A/A-negative-control"},"rows":rows,"throughputRatio":throughput,"p95Ratio":p95,"reference10PercentPass":throughput>=0.9&&p95<=1.1,"scope":"Explicit diagnostic order; ratios never replace the canonical foreground/background phase gate."}),
	);
	super::support::lifecycle::control("stop").await;
	if observe {
		assert_eq!(control("metadata-fixture", json!({"route":"A","metadata":null})).await, 200);
	}
	versioned::cleanup_unversioned(&sources).await;
	versioned::cleanup_unversioned(&background_sources).await;
	f.stop().await;
}
