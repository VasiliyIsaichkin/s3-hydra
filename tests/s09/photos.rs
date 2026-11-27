use super::{
	control::{control, control_json},
	data, scale_support,
	support::Fixture,
	versioned,
};
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::io::AsyncWriteExt;

pub(crate) async fn client(input: Value) -> Value {
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p09-photo-client.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(Duration::from_secs(90), child.wait_with_output()).await.unwrap().unwrap();
	let result: Value = serde_json::from_slice(&output.stdout).expect("sanitized photo result");
	scale_support::save("p09-photo-client-last.json", &result);
	assert!(
		output.status.success() && result["status"] == "PASS",
		"photo client failed: {}; see p09-photo-client-last.json",
		result["measurements"]
	);
	result
}

pub(crate) async fn schedule(f: &Fixture, source: uuid::Uuid, background: bool) {
	super::support::lifecycle::control("stop").await;
	let db = f.owner.get().await.unwrap();
	// Test scheduling control only. Read-only baseline work has no native mutations.
	db.batch_execute("UPDATE observation_checkpoint SET next_run_at=clock_timestamp()+interval '24 hours',lease_owner=NULL,lease_until=NULL")
		.await
		.unwrap();
	if background {
		db.execute("UPDATE observation_checkpoint SET next_run_at=clock_timestamp() WHERE source_id=$1", &[&source])
			.await
			.unwrap();
	}
	drop(db);
	scale_support::profile("release", 1).await;
}

fn median(mut v: Vec<f64>) -> f64 {
	v.sort_by(f64::total_cmp);
	v[v.len() / 2]
}

pub async fn run() {
	run_selected(None).await;
}
#[allow(dead_code)]
pub async fn run_focus() {
	run_selected(Some((65536, 32))).await;
}
#[allow(dead_code)]
pub async fn run_focus_1m() {
	run_selected(Some((1048576, 32))).await;
}
async fn run_selected(focus: Option<(usize, usize)>) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	for size in [65536, 262144, 1048576] {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(format!("t09-photo-{size}"))
			.content_type("image/jpeg")
			.body(vec![37u8; size].into())
			.send()
			.await
			.unwrap();
	}
	versioned::settled_within(&f, bucket, Duration::from_secs(30)).await;
	let background_bucket = f.bucket().await;
	let background_sources = versioned::unversioned_sources(&f, background_bucket).await;
	let background_source = background_sources[0].0;
	super::support::lifecycle::control("stop").await;
	let admin = f.login().await;
	let path = format!("/buckets/{background_bucket}/sources/{background_source}");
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
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let mut rows = Vec::new();
	for size in [1048576, 262144, 65536] {
		for concurrency in [128, 32] {
			if focus.is_some_and(|case| case != (size, concurrency)) {
				continue;
			}
			for repeat in 0..3 {
				for background in if repeat == 1 { [true, false] } else { [false, true] } {
					schedule(&f, background_source, background).await;
					let a = control_json("stats", json!({"route":"A"})).await;
					let b = control_json("stats", json!({"route":"B"})).await;
					let pg = scale_support::pg(&f).await;
					let result=client(json!({"runId":manifest["runId"],"endpoint":format!("https://localhost:{}",manifest["ports"]["s3Lb"].as_u64().unwrap()),"bucket":bucket,"key":format!("t09-photo-{size}"),"access":keys["sensitive"]["accessKeyId"],"secret":keys["sensitive"]["secretAccessKey"],"size":size,"byte":37,"concurrency":concurrency})).await;
					let after = control_json("stats", json!({"route":"A"})).await;
					let after_b = control_json("stats", json!({"route":"B"})).await;
					assert_eq!(
						b["operations"]["get"], after_b["operations"]["get"],
						"healthy primary photos must not read fallback"
					);
					let pages = after["controlledMetadataResponses"].as_u64().unwrap() - a["controlledMetadataResponses"].as_u64().unwrap();
					assert!(if background { pages >= 3 } else { pages == 0 }, "background evidence mismatch: {pages}");
					let wave = &result["backgroundWave"];
					assert!(
						if background {
							wave["pages"].as_u64().unwrap() > 0 || wave["yielded"] == true
						} else {
							wave["pages"] == 0
						},
						"actual measurement window must prove scan progress or foreground deferral: {wave}"
					);
					rows.push(json!({"size":size,"concurrency":concurrency,"repeat":repeat,"background":background,"backgroundPages":pages,"pgBefore":pg,"pgAfter":scale_support::pg(&f).await,"nativeBefore":a,"nativeAfter":after,"result":result}));
					scale_support::save(
						if focus.is_none() {
							"p09-photos-progress.json"
						} else {
							"p09-photos-focus-progress.json"
						},
						&json!({"rows":rows}),
					);
				}
			}
		}
	}
	let mut gates = Vec::new();
	for size in [65536, 262144, 1048576] {
		for concurrency in [32, 128] {
			if focus.is_some_and(|case| case != (size, concurrency)) {
				continue;
			}
			let values = |background: bool, metric: &str| {
				rows.iter()
					.filter(|r| r["size"] == size && r["concurrency"] == concurrency && r["background"] == background)
					.map(|r| {
						if metric == "throughput" {
							r["result"]["measurements"]["bytesPerSecond"].as_f64().unwrap()
						} else {
							r["result"]["measurements"]["ttfbMs"]["p95"].as_f64().unwrap()
						}
					})
					.collect::<Vec<_>>()
			};
			let throughput = median(values(true, "throughput")) / median(values(false, "throughput"));
			let p95 = median(values(true, "p95")) / median(values(false, "p95"));
			gates.push(json!({"size":size,"concurrency":concurrency,"throughputRatio":throughput,"p95Ratio":p95,"pass":throughput>=0.9 && p95<=1.1}));
		}
	}
	scale_support::save(
		if focus.is_none() { "p09-photos.json" } else { "p09-photos-focus.json" },
		&json!({"rows":rows,"gates":gates,"scope":"release local MinIO; three paired runs per size/concurrency, default LIST1/s,64MiB/32 slots per instance; engineering regression threshold, not production SLO"}),
	);
	assert_eq!(
		rows.len(),
		if focus.is_none() { 36 } else { 6 },
		"full acceptance cannot silently turn into the focused diagnostic"
	);
	assert!(
		gates.iter().all(|g| g["pass"] == true),
		"photo background regression gate failed; see p09-photos.json"
	);
	super::support::lifecycle::control("stop").await;
	assert_eq!(control("metadata-fixture", json!({"route":"A","metadata":null})).await, 200);
	versioned::cleanup_unversioned(&sources).await;
	versioned::cleanup_unversioned(&background_sources).await;
	f.stop().await;
}
