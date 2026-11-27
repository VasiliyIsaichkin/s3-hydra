use super::{control::control, scale_support, support::Fixture, versioned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub async fn run() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let native = &sources[0].1;
	const COUNT: usize = 30_000_000;
	let oracle = std::process::Command::new("bun")
		.args(["tools/lab/p09-stream-oracle.ts", &COUNT.to_string()])
		.current_dir(env!("CARGO_MANIFEST_DIR"))
		.output()
		.unwrap();
	assert!(oracle.status.success());
	let oracle: Value = serde_json::from_slice(&oracle.stdout).unwrap();
	assert_eq!(
		control(
			"metadata-fixture",
			json!({"route":"A","metadata":{"bucket":native.descriptor.bucket,"count":COUNT}})
		)
		.await,
		200
	);
	let before = scale_support::resources();
	let started = std::time::Instant::now();
	let mut token = None;
	let mut count = 0usize;
	let mut pages = 0usize;
	let mut hash = Sha256::new();
	loop {
		let page = native
			.client
			.list_objects_v2()
			.bucket(&native.descriptor.bucket)
			.max_keys(1000)
			.set_continuation_token(token.clone())
			.send()
			.await
			.unwrap();
		assert!(page.contents().len() <= 1000);
		for object in page.contents() {
			let expected = format!("photo-{count:08}");
			assert_eq!(object.key(), Some(expected.as_str()));
			assert_eq!(object.size(), Some(1));
			hash.update(expected.as_bytes());
			hash.update(b"\n");
			count += 1;
		}
		pages += 1;
		if page.is_truncated() != Some(true) {
			break;
		}
		let next = page.next_continuation_token().expect("truncated pages need a cursor").to_owned();
		assert_ne!(token.as_ref(), Some(&next));
		token = Some(next);
	}
	let actual = hash.finalize().iter().map(|b| format!("{b:02x}")).collect::<String>();
	assert_eq!(count, COUNT);
	assert_eq!(pages, 30_000);
	assert_eq!(actual, oracle["sha256"].as_str().unwrap());
	scale_support::save(
		"p09-scale-stream-30000000.json",
		&json!({"count":count,"pages":pages,"sha256":actual,"oracle":oracle,"elapsedSeconds":started.elapsed().as_secs_f64(),"resourceBefore":before,"resourceAfter":scale_support::resources(),"scope":"30M ordered LIST entries over actual HTTPS/AWS SDK and bounded pages; not a 30M PG catalogue, native payload or provider performance test"}),
	);
	assert_eq!(control("metadata-fixture", json!({"route":"A","metadata":null})).await, 200);
	versioned::cleanup(&sources).await;
	f.stop().await;
}
