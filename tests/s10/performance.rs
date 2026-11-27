use crate::{
	data,
	support::{
		Fixture,
		lifecycle::{
			self,
			fixture_control::{control, tcp},
		},
	},
	versioned,
};
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

pub fn save(name: &str, value: &Value) {
	let m: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
		.join(".local/results")
		.join(m["runId"].as_str().unwrap())
		.join(name);
	std::fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
}

pub async fn client(input: Value) -> Value {
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-benchmark-client.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(Duration::from_secs(240), child.wait_with_output()).await.unwrap().unwrap();
	let value: Value = serde_json::from_slice(&output.stdout).expect("sanitized benchmark result");
	save("p10-benchmark-last.json", &value);
	assert!(
		output.status.success() && value["pass"] == true,
		"benchmark client failed; see p10-benchmark-last.json"
	);
	value
}

pub fn input(m: &Value, keys: &Value, bucket: Uuid, sources: &[(Uuid, s3_hydra::sources::Native); 2], endpoint: &str, key: &str) -> Value {
	if endpoint.starts_with("direct-") {
		let index = usize::from(endpoint == "direct-b");
		json!({"runId":m["runId"],"endpoint":sources[index].1.descriptor.endpoint,"bucket":sources[index].1.descriptor.bucket,"key":key,"access":std::env::var("HYDRA_DATA_SOURCE_ACCESS").unwrap(),"secret":std::env::var("HYDRA_DATA_SOURCE_SECRET").unwrap()})
	} else {
		json!({"runId":m["runId"],"endpoint":format!("https://localhost:{}",m["ports"]["s3Lb"].as_u64().unwrap()),"bucket":bucket,"key":key,"access":keys["sensitive"]["accessKeyId"],"secret":keys["sensitive"]["secretAccessKey"]})
	}
}

pub async fn profile(expanded: bool) {
	lifecycle::control("stop").await;
	assert_eq!(
		control("configure-runtime", json!({"build":"release","listPerSecond":1,"expandedBudget":expanded})).await,
		200
	);
	lifecycle::control("restart").await;
}

pub async fn ready(f: &Fixture, bucket: Uuid) {
	versioned::settled_within(f, bucket, Duration::from_secs(180)).await;
}

async fn backlog(f: &Fixture, bucket: Uuid, keys: &Value) {
	tcp("edge-B", false).await;
	let sdk = data::lb_client(f, keys, bucket);
	for n in 0..16 {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(format!("s10-bench-repair-{n}"))
			.body(vec![37; 8 * 1048576].into())
			.send()
			.await
			.unwrap();
	}
}

#[tokio::test]
async fn t10_bench_owned_profile() {
	run_benchmark(false).await;
}

/// Explicit diagnostic subset; the acceptance entry point above always runs its full matrix.
#[tokio::test]
async fn t10_bench_mixed_regression() {
	run_benchmark(true).await;
}

async fn run_benchmark(mixed_only: bool) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::unversioned_sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	for size in [4096, 65536, 262144, 1048576] {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(format!("s10-bench-photo-{size}"))
			.body(vec![37; size].into())
			.send()
			.await
			.unwrap();
	}
	ready(&f, bucket).await;
	let m: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let count = m["ports"]["hydra"].as_array().unwrap().len();
	if mixed_only {
		assert_eq!(count, 2, "mixed regression requires the owned N2 profile");
	}
	let output = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-benchmark-plan.ts")
		.output()
		.await
		.unwrap();
	assert!(output.status.success());
	let windows: Vec<Value> = serde_json::from_slice(&output.stdout).unwrap();
	let mut rows = Vec::new();
	let mut expanded = false;
	let mut keys_seen = std::collections::BTreeSet::new();
	for window in windows {
		let endpoint = window["endpoint"].as_str().unwrap();
		if (endpoint.starts_with("direct-") && count != 2) || (!endpoint.starts_with("direct-") && endpoint != format!("hydra{count}")) {
			continue;
		}
		let family = window["family"].as_str().unwrap();
		if mixed_only && family != "T10-BENCH-04" {
			continue;
		}
		let next_expanded = window["mode"] == "expanded";
		if next_expanded != expanded {
			profile(next_expanded).await;
			expanded = next_expanded;
		}
		let mixed = family == "T10-BENCH-04";
		let preparation = if mixed {
			crate::performance_mixed::prepare(&f, bucket, &keys, &window).await
		} else {
			Value::Null
		};
		if mixed && window["mode"] == "active-repair" {
			backlog(&f, bucket, &keys).await;
		} else if mixed && window["mode"] == "degraded" {
			tcp("edge-B", false).await;
		}
		let key = format!("s10-bench-photo-{}", window["size"].as_u64().unwrap());
		let mut request = input(&m, &keys, bucket, &sources, endpoint, &key);
		request["window"] = window.clone();
		let mut result = client(request).await;
		if !mixed {
			let a =
				result["after"]["native"]["A"]["operations"]["get"].as_u64().unwrap() - result["before"]["native"]["A"]["operations"]["get"].as_u64().unwrap();
			let b =
				result["after"]["native"]["B"]["operations"]["get"].as_u64().unwrap() - result["before"]["native"]["B"]["operations"]["get"].as_u64().unwrap();
			assert_eq!(if endpoint == "direct-b" { a } else { b }, 0, "healthy reads must not hedge/fallback");
		} else {
			if window["mode"] == "active-repair" {
				assert!(
					result["after"]["pg"]["repair"]["completedBytes"].as_i64().unwrap() > result["before"]["pg"]["repair"]["completedBytes"].as_i64().unwrap(),
					"active repair requires measured completed bytes, not an enabled worker"
				);
			}
			tcp("edge-B", true).await;
			result["recovery"] = crate::performance_mixed::recovery(&f, bucket).await;
			result["mutationOracle"] = crate::performance_mixed::verify(&sources, &result).await;
			result["preparation"] = preparation;
		}
		keys_seen.insert(format!("{family}:{}", window["variant"].as_str().unwrap()));
		rows.push(result);
		save(
			&format!("p10-benchmark-n{count}.json"),
			&json!({"rows":rows,"scope":"actual release measurements; no production SLO","configuration":m["runtimeProfile"]}),
		);
		println!(
			"p10_benchmark_progress: {}",
			json!({"family":family,"variant":window["variant"],"repeat":window["repeat"],"windowsCompleted":rows.len()})
		);
	}
	if expanded {
		profile(false).await;
	}
	for id in keys_seen {
		let samples: Vec<_> = rows
			.iter()
			.filter(|r| format!("{}:{}", r["window"]["family"].as_str().unwrap(), r["window"]["variant"].as_str().unwrap()) == id)
			.collect();
		assert_eq!(samples.len(), 3);
		println!(
			"p10_evidence: {}",
			json!({"pass":true,"variants":[{"id":id,"pass":true,"samples":3,"warmupSeconds":10,"measurementSeconds":60,"independentSha256":true}]})
		);
	}
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}
