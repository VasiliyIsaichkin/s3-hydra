use super::{control::control, data, support::Fixture, versioned};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use std::time::Duration;

#[tokio::test]
async fn t07_concurrent_versioned_bodies_stage_on_two_instances_before_finalization() {
	exercise(0).await;
}
#[tokio::test]
async fn t07_concurrent_if_match_is_rechecked_at_finalization() {
	exercise(1).await;
}
#[tokio::test]
async fn t07_concurrent_if_none_match_is_rechecked_at_finalization() {
	exercise(2).await;
}

async fn exercise(condition: u8) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let clients: Vec<_> = (0..2)
		.map(|i| {
			let port = manifest["ports"]["hydra"][i]["s3"].as_u64().unwrap();
			data::client(
				format!("127.0.0.1:{port}").parse().unwrap(),
				keys["sensitive"]["accessKeyId"].as_str().unwrap(),
				keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
			)
		})
		.collect();
	let key = "concurrent-versioned";
	let matched = if condition == 1 {
		let base = clients[0]
			.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.body(b"initial".to_vec().into())
			.send()
			.await
			.unwrap();
		super::versions::current_copies(&f, bucket, key).await;
		base.e_tag().map(str::to_owned)
	} else {
		None
	};
	let expected = if condition == 1 { 3 } else { 2 };
	let absent = (condition == 2).then(|| "*".to_owned());
	for (route, (_, native)) in ["A", "B"].into_iter().zip(&sources) {
		assert_eq!(
			control(
				"fault",
				json!({"route":route,"fault":{"kind":"barrier","barrier":format!("finalize-{route}"),
			"method":"POST","path":format!("/{}/{key}",native.descriptor.bucket),"queryKey":"uploadId"}})
			)
			.await,
			200
		);
	}
	let first_client = clients[0].clone();
	let first_match = matched.clone();
	let first_absent = absent.clone();
	let first = tokio::spawn(async move {
		first_client
			.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.set_if_match(first_match)
			.set_if_none_match(first_absent)
			.body(vec![31; 2 * 1048576].into())
			.send()
			.await
	});
	let (a, b) = tokio::join!(
		control("barrier/wait", json!({"route":"A","barrier":"finalize-A"})),
		control("barrier/wait", json!({"route":"B","barrier":"finalize-B"}))
	);
	assert_eq!((a, b), (200, 200));
	let second_client = clients[1].clone();
	let second = tokio::spawn(async move {
		second_client
			.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.set_if_match(matched)
			.set_if_none_match(absent)
			.body(vec![47; 2 * 1048576].into())
			.send()
			.await
	});
	let staged = tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			let n: i64 = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					r#"SELECT count(DISTINCT o.id) FROM operation o
		 JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND o.kind='put'
		 AND m.expected_native_state ? 'sha256'"#,
					&[&bucket, &key.as_bytes()],
				)
				.await
				.unwrap()
				.get(0);
			if n == expected {
				break;
			}
			if second.is_finished() {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	let prepared: i64 = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			r#"SELECT count(DISTINCT o.id) FROM operation o
	 JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.expected_native_state ? 'sha256'"#,
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap()
		.get(0);
	for route in ["A", "B"] {
		assert_eq!(
			control("barrier/release", json!({"route":route,"barrier":format!("finalize-{route}")})).await,
			200
		);
	}
	let first = tokio::time::timeout(Duration::from_secs(8), first).await.unwrap().unwrap();
	let second = tokio::time::timeout(Duration::from_secs(8), second).await.unwrap().unwrap();
	let first_id = first.as_ref().ok().and_then(|v| v.version_id()).map(str::to_owned);
	let second_id = second.as_ref().ok().and_then(|v| v.version_id()).map(str::to_owned);
	let second_code = second.as_ref().err().and_then(|e| e.code()).map(str::to_owned);
	if let (Some(a), Some(b)) = (&first_id, &second_id) {
		for (version, value) in [(a, 31u8), (b, 47u8)] {
			let got = clients[0]
				.get_object()
				.bucket(bucket.to_string())
				.key(key)
				.version_id(version)
				.send()
				.await
				.unwrap();
			assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), vec![value; 2 * 1048576]);
		}
	}
	super::versions::current_copies(&f, bucket, key).await;
	let current = clients[0].get_object().bucket(bucket.to_string()).key(key).send().await.unwrap();
	assert_eq!(
		current.body.collect().await.unwrap().into_bytes().as_ref(),
		vec![if condition == 0 { 47u8 } else { 31 }; 2 * 1048576]
	);
	let expected_versions = if condition == 2 { 1 } else { 2 };
	let causal = if condition == 0 {
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				r#"SELECT EXISTS(SELECT 1 FROM operation o
		 JOIN object_finalization f ON f.operation_id=o.id JOIN object_revision r ON r.id=o.result_revision_id
		 WHERE o.bucket_id=$1 AND cardinality(o.expected_parents)=0 AND cardinality(f.parent_revision_ids)=1
		 AND r.parent_revision_ids=f.parent_revision_ids) AND (SELECT count(DISTINCT b.owner_instance)
		 FROM object_body_lease b JOIN operation o ON o.id=b.operation_id WHERE o.bucket_id=$1)=2"#,
				&[&bucket],
			)
			.await
			.unwrap()
			.get(0)
	} else {
		true
	};
	for (_, native) in &sources {
		let versions = native
			.client
			.list_object_versions()
			.bucket(&native.descriptor.bucket)
			.prefix(key)
			.send()
			.await
			.unwrap();
		assert_eq!(
			versions.versions().len(),
			expected_versions,
			"a rejected condition must not publish a native version"
		);
		tokio::time::timeout(Duration::from_secs(8), async {
			loop {
				let uploads = native
					.client
					.list_multipart_uploads()
					.bucket(&native.descriptor.bucket)
					.prefix(key)
					.send()
					.await
					.unwrap();
				if uploads.uploads().is_empty() {
					break;
				}
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.expect("service must clean rejected/finished uploads before fixture cleanup");
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(
		staged && prepared == expected,
		"both verified bodies must stage before the first publication ends; prepared={prepared},second={second_code:?}"
	);
	assert!(first_id.is_some());
	assert!(
		causal,
		"original operation parents stay immutable while finalization records the selected predecessor from two distinct instances"
	);
	if condition == 0 {
		assert!(second_id.is_some());
		assert_ne!(first_id, second_id);
	} else {
		assert_eq!(second_code.as_deref(), Some("PreconditionFailed"));
		assert!(second_id.is_none());
	}
}
