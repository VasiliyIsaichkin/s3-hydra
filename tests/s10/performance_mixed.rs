use crate::{data, performance::ready, support::Fixture};
use aws_sdk_s3::error::ProvideErrorMetadata;
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use std::{
	process::Stdio,
	time::{Duration, Instant},
};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

/// A measured backlog drain, not a provider timeout or a product RTO guarantee.
pub async fn recovery(f: &Fixture, bucket: Uuid) -> Value {
	let started = Instant::now();
	let mut progress = Vec::new();
	let mut previous = None;
	loop {
		let row = f.state.pool.get().await.unwrap().query_one(
			"SELECT (SELECT count(*) FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND j.state<>'complete'),(SELECT count(*) FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND m.request_phase IN ('publish_armed','publish_dispatched','native_completed'))", &[&bucket]
		).await.unwrap();
		let counts = (row.get::<_, i64>(0), row.get::<_, i64>(1));
		if previous != Some(counts) {
			if progress.len() < 4096 {
				progress.push(json!({"ms":started.elapsed().as_millis(),"jobs":counts.0,"transports":counts.1}));
			}
			previous = Some(counts);
		}
		if counts == (0, 0) {
			break;
		}
		if started.elapsed() >= Duration::from_secs(900) {
			crate::performance::save(
				"p10-mixed-recovery-timeout.json",
				&json!({"progress":progress,"waitMs":started.elapsed().as_millis()}),
			);
			panic!("mixed backlog did not converge within the benchmark's 15-minute recovery budget");
		}
		tokio::time::sleep(Duration::from_millis(250)).await;
	}
	json!({"waitMs":started.elapsed().as_millis(),"budgetMs":900000,"progress":progress,"scope":"after B restore; no production RTO claim"})
}

/// Preparation is outside the measured window and happens while both sources work.
pub async fn prepare(f: &Fixture, bucket: Uuid, keys: &Value, window: &Value) -> Value {
	let started = Instant::now();
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/benchmark-mixed.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(window.to_string().as_bytes()).await.unwrap();
	let output = child.wait_with_output().await.unwrap();
	assert!(output.status.success());
	let corpus: Vec<String> = serde_json::from_slice(&output.stdout).unwrap();
	assert_eq!(corpus.len(), 1280);
	assert_eq!(corpus.iter().collect::<std::collections::BTreeSet<_>>().len(), corpus.len());
	let sdk = data::lb_client(f, keys, bucket);
	stream::iter(corpus.iter())
		.for_each_concurrent(16, |key| {
			let sdk = sdk.clone();
			async move {
				sdk.put_object()
					.bucket(bucket.to_string())
					.key(key)
					.body(vec![37; 65536].into())
					.send()
					.await
					.unwrap();
			}
		})
		.await;
	ready(f, bucket).await;
	json!({"deleteCorpus":corpus.len(),"size":65536,"prepareMs":started.elapsed().as_millis(),"settledBeforeFault":true,"concurrency":16})
}

/// Validate every ACKed mutation after B is restored, separately from the timed window.
pub async fn verify(sources: &[(Uuid, s3_hydra::sources::Native); 2], result: &Value) -> Value {
	let started = Instant::now();
	let mut count = 0;
	for phase in ["warmup", "result"] {
		let mutations = result[phase]["mutations"].as_array().unwrap();
		assert!(!mutations.is_empty());
		let unique: std::collections::BTreeSet<_> = mutations.iter().map(|v| v["key"].as_str().unwrap()).collect();
		assert_eq!(unique.len(), mutations.len(), "no reused mutation keys");
		stream::iter(mutations)
			.for_each_concurrent(16, |mutation| async move {
				let key = mutation["key"].as_str().unwrap();
				assert!(key.starts_with("s10-bench-mixed-") && key.len() < 160);
				for (_, native) in sources {
					let raw = native.client.get_object().bucket(&native.descriptor.bucket).key(key).send().await;
					if mutation["method"] == "DELETE" {
						assert_eq!(raw.unwrap_err().code(), Some("NoSuchKey"));
					} else {
						assert_eq!(mutation["method"], "PUT");
						let response = raw.unwrap();
						assert_eq!(response.content_length(), Some(65536));
						let bytes = response.body.collect().await.unwrap().into_bytes();
						assert_eq!(bytes.len(), 65536);
						assert!(bytes.iter().all(|b| *b == 37));
					}
				}
			})
			.await;
		count += mutations.len();
	}
	json!({"pass":true,"mutations":count,"nativeChecks":count*2,"verifyMs":started.elapsed().as_millis(),"oracle":"every ACKed PUT exact 65536 repeated bytes; every DELETE absent on A and B"})
}
