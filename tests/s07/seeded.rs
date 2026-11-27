use super::{data, support::Fixture, versioned};
use aws_sdk_s3::Client;

struct Version {
	id: String,
	body: Option<Vec<u8>>,
	removed: bool,
}

#[tokio::test]
async fn t07_concurrent_seeded_mutation_history_has_no_resurrection() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let name = bucket.to_string();
	let mut model: Vec<Vec<Version>> = (0..6).map(|_| Vec::new()).collect();
	let mut seed = 707u64;
	for step in 0..120 {
		seed ^= seed << 13;
		seed ^= seed >> 7;
		seed ^= seed << 17;
		let index = (seed % 6) as usize;
		let key = format!("seeded-{index}");
		let versions = &mut model[index];
		let action = (seed >> 8) % 4;
		match action {
			0 | 1 => {
				let body = format!("seed707-step{step}-key{index}").into_bytes();
				let put = sdk.put_object().bucket(&name).key(&key).body(body.clone().into()).send().await.unwrap();
				versions.push(Version {
					id: put.version_id.unwrap(),
					body: Some(body),
					removed: false,
				});
			}
			2 => {
				let marker = sdk.delete_object().bucket(&name).key(&key).send().await;
				if marker.is_err() {
					let rows=f.state.pool.get().await.unwrap().query("SELECT jsonb_build_object('kind',o.kind,'state',o.state,'phase',m.request_phase,'receipt',m.native_result) FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2",&[&bucket,&key.as_bytes()]).await.unwrap();
					let facts: Vec<serde_json::Value> = rows.iter().map(|r| r.get(0)).collect();
					for (_, source) in &sources {
						let listing = source
							.client
							.list_object_versions()
							.bucket(&source.descriptor.bucket)
							.prefix(&key)
							.send()
							.await
							.unwrap();
						let mode = source.client.get_bucket_versioning().bucket(&source.descriptor.bucket).send().await.unwrap();
						eprintln!(
							"native mode={:?} versions={} markers={:?}",
							mode.status(),
							listing.versions().len(),
							listing.delete_markers().iter().map(|v| (v.version_id(), v.is_latest())).collect::<Vec<_>>()
						);
						let head = source.client.head_object().bucket(&source.descriptor.bucket).key(&key).send().await;
						eprintln!(
							"seed707 step{step} native HEAD {:?}",
							head.as_ref().err().and_then(|e| e.raw_response().map(|r| (
								r.status().as_u16(),
								r.headers().get("x-amz-version-id"),
								r.headers().get("x-amz-delete-marker")
							)))
						);
					}
					panic!("seed707 step{step} delete failed {facts:?}");
				}
				let marker = marker.unwrap();
				assert_eq!(marker.delete_marker(), Some(true));
				versions.push(Version {
					id: marker.version_id.unwrap(),
					body: None,
					removed: false,
				});
			}
			_ => {
				let active: Vec<_> = versions.iter_mut().filter(|v| !v.removed).collect();
				if !active.is_empty() {
					let count = active.len();
					let victim = active.into_iter().nth(((seed >> 16) as usize) % count).unwrap();
					let removed = sdk.delete_object().bucket(&name).key(&key).version_id(&victim.id).send().await;
					if removed.is_err() {
						let rows=f.state.pool.get().await.unwrap().query("SELECT jsonb_build_object('kind',o.kind,'context',o.policy_context,'state',o.state,'phase',m.request_phase,'expected',m.expected_native_state,'receipt',m.native_result) FROM operation o LEFT JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2",&[&bucket,&key.as_bytes()]).await.unwrap();
						let facts: Vec<serde_json::Value> = rows.iter().map(|r| r.get(0)).collect();
						panic!("seed707 step{step} exact deletion failed {facts:?}");
					}
					victim.removed = true;
				}
			}
		}
		versioned::settled(&f, bucket).await;
		let current = versions.iter().rev().find(|v| !v.removed).and_then(|v| v.body.as_deref());
		assert_current(&sdk, &name, &key, current).await;
		if step % 20 == 19 {
			let list = sdk.list_object_versions().bucket(&name).send().await.unwrap();
			let expected = model.iter().flatten().filter(|v| !v.removed).count();
			assert_eq!(list.versions().len() + list.delete_markers().len(), expected, "seed707 step{step}");
		}
	}
	for (index, versions) in model.iter().enumerate() {
		let current = versions.iter().rev().find(|v| !v.removed).and_then(|v| v.body.as_deref());
		for (_, source) in &sources {
			assert_current(&source.client, &source.descriptor.bucket, &format!("seeded-{index}"), current).await;
		}
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
}

async fn assert_current(client: &Client, bucket: &str, key: &str, expected: Option<&[u8]>) {
	let got = client.get_object().bucket(bucket).key(key).send().await;
	match expected {
		Some(body) => assert_eq!(got.unwrap().body.collect().await.unwrap().into_bytes().as_ref(), body),
		None => assert!(got.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404))),
	}
}
