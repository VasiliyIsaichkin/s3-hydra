use crate::{
	data,
	performance::{client, input, ready, save},
	support::{Fixture, lifecycle::fixture_control::tcp},
	versioned,
};
use serde_json::{Value, json};
use std::time::Instant;
use uuid::Uuid;

pub async fn run(f: &Fixture, bucket: Uuid, keys: &Value, sources: &[(Uuid, s3_hydra::sources::Native); 2], m: &Value) {
	let mut rows = Vec::new();
	let mut raw_oracles = Vec::new();
	let mut recovery = Vec::new();
	for endpoint in ["direct-a", "direct-b", "hydra2", "hydra2-degraded"] {
		for (size, label) in [(67108864, "64m"), (1073741824, "1g")] {
			for repeat in 1..=3 {
				let degraded = endpoint == "hydra2-degraded";
				if degraded {
					tcp("edge-B", false).await;
				}
				let key = format!("s10-bench-stream-{endpoint}-{label}-{repeat}");
				for method in ["PUT", "GET"] {
					let mut request = input(m, keys, bucket, sources, endpoint, &key);
					request["transfer"] = json!({"method":method,"size":size});
					let result = client(request).await;
					rows.push(json!({"variant":format!("{endpoint}-{label}-{}",method.to_lowercase()),"repeat":repeat,"result":result}));
					save("p10-stream-transfers.json", &json!({"rows":rows,"rawOracles":raw_oracles,"recovery":recovery}));
				}
				if degraded {
					tcp("edge-B", true).await;
				}
				if endpoint.starts_with("hydra") {
					let convergence_started = Instant::now();
					ready(f, bucket).await;
					recovery.push(json!({"endpoint":endpoint,"bytes":size,"repeat":repeat,"waitMs":convergence_started.elapsed().as_millis(),"after":if degraded{"restore_b"}else{"get_response"}}));
					save("p10-stream-transfers.json", &json!({"rows":rows,"rawOracles":raw_oracles,"recovery":recovery}));
					for native in ["direct-a", "direct-b"] {
						let mut request = input(m, keys, bucket, sources, native, &key);
						request["transfer"] = json!({"method":"GET","size":size});
						let verified = client(request).await;
						assert_eq!(verified["result"]["bytes"], size);
						raw_oracles.push(json!({"endpoint":native,"bytes":size,"repeat":repeat,"key":key,"result":verified}));
						save("p10-stream-transfers.json", &json!({"rows":rows,"rawOracles":raw_oracles,"recovery":recovery}));
					}
					data::lb_client(f, keys, bucket)
						.delete_object()
						.bucket(bucket.to_string())
						.key(&key)
						.send()
						.await
						.unwrap();
					ready(f, bucket).await;
				} else {
					let index = usize::from(endpoint == "direct-b");
					let n = &sources[index].1;
					n.client.delete_object().bucket(&n.descriptor.bucket).key(&key).send().await.unwrap();
				}
			}
			for method in ["put", "get"] {
				let variant = format!("{endpoint}-{label}-{method}");
				assert_eq!(rows.iter().filter(|r| r["variant"] == variant).count(), 3);
				println!(
					"p10_evidence: {}",
					json!({"pass":true,"variants":[{"id":format!("T10-BENCH-03:{variant}"),"pass":true,"samples":3,"bytesPerSample":size,"generatorChunkBytes":65536,"rawReplicaOracles":endpoint.starts_with("hydra"),"p99":"insufficient samples"}]})
				);
			}
		}
	}
}

#[tokio::test]
async fn t10_bench_streams() {
	let m: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	assert_eq!(m["ports"]["hydra"].as_array().unwrap().len(), 2, "stream matrix requires the owned N2 profile");
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::unversioned_sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	run(&f, bucket, &keys, &sources, &m).await;
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}
