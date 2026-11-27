use super::{control::control, data, support::Fixture, versioned};
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn t07_late_versioned_put_preserves_both_versions_and_native_current() {
	late(false).await;
}

#[tokio::test]
async fn t07_late_versioned_put_allows_current_logical_if_match() {
	late(true).await;
}

async fn late(conditional: bool) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "late-versioned-put";
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"barrier","barrier":"old-version","method":"PUT","path":format!("/{}/{key}",sources[1].1.descriptor.bucket)}})
		)
		.await,
		200
	);
	let first = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"first-version".to_vec().into())
		.send()
		.await
		.unwrap();
	assert_eq!(control("barrier/wait", json!({"route":"B","barrier":"old-version"})).await, 200);
	let writer = sdk.clone();
	let etag = conditional.then(|| first.e_tag.clone().unwrap());
	let mut writing = tokio::spawn(async move {
		writer
			.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.set_if_match(etag)
			.body(b"newer-version".to_vec().into())
			.send()
			.await
	});
	let early = tokio::time::timeout(Duration::from_secs(2), &mut writing).await;
	let finished = early.is_ok();
	assert_eq!(control("barrier/release", json!({"route":"B","barrier":"old-version"})).await, 200);
	let second = match early {
		Ok(result) => result.unwrap().unwrap(),
		Err(_) => writing.await.unwrap().unwrap(),
	};
	versioned::settled(&f, bucket).await;
	let mut exact = true;
	for (id, bytes) in [
		(first.version_id().unwrap(), b"first-version".as_slice()),
		(second.version_id().unwrap(), b"newer-version".as_slice()),
	] {
		let output = sdk.get_object().bucket(bucket.to_string()).key(key).version_id(id).send().await.unwrap();
		exact &= output.body.collect().await.unwrap().into_bytes().as_ref() == bytes;
	}
	let raw = sources[1]
		.1
		.client
		.get_object()
		.bucket(&sources[1].1.descriptor.bucket)
		.key(key)
		.send()
		.await
		.unwrap();
	let current = raw.body.collect().await.unwrap().into_bytes();
	let a = sources[0]
		.1
		.client
		.list_object_versions()
		.bucket(&sources[0].1.descriptor.bucket)
		.prefix(key)
		.send()
		.await
		.unwrap();
	let a_versions = a.versions().len();
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(
		finished,
		"a committed Enabled PUT on another source must not block the next version while an older non-destructive publication is pending"
	);
	assert!(exact, "both acknowledged versions must remain independently readable");
	assert_eq!(a_versions, 2, "source A has no late effect and must not receive an extra selection copy");
	assert_eq!(
		current.as_ref(),
		b"newer-version",
		"late old publication must be followed by native current reselection"
	);
}
