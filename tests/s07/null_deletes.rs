use super::{data, support::Fixture, versioned, versions::current_copies};

#[tokio::test]
async fn t07_delete_never_enabled_exact_null() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t07-null-delete-{}", uuid::Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"null".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, &key).await;
	let result = sdk.delete_object().bucket(bucket.to_string()).key(&key).version_id("null").send().await;
	let absent = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404));
	for (_, native) in sources {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
	assert!(
		result.is_ok(),
		"exact null deletion in a never-enabled bucket must be supported without claiming immutable history"
	);
	assert!(absent);
}

#[tokio::test]
async fn t07_delete_suspended_null_and_null_marker_reveal_enabled_history() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "suspended-null-delete";
	let old = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"old-uuid".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, key).await;
	Box::pin(versioned::suspend(&f, bucket, &sources)).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"null-current".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, key).await;
	let removed = sdk.delete_object().bucket(bucket.to_string()).key(key).version_id("null").send().await;
	let mut marker_ok = false;
	let mut revealed = false;
	let mut diag = String::new();
	if removed.is_ok() {
		current_copies(&f, bucket, key).await;
		let marker = sdk.delete_object().bucket(bucket.to_string()).key(key).send().await;
		diag = format!(
			"marker={:?}",
			marker
				.as_ref()
				.map(|m| (m.version_id(), m.delete_marker()))
				.map_err(|e| e.raw_response().map(|r| r.status().as_u16()))
		);
		if marker.is_err() {
			for (_, native) in &sources {
				let list = native
					.client
					.list_object_versions()
					.bucket(&native.descriptor.bucket)
					.prefix(key)
					.send()
					.await
					.unwrap();
				diag.push_str(&format!(
					" native versions={:?} markers={:?}",
					list.versions().iter().map(|v| (v.version_id(), v.is_latest())).collect::<Vec<_>>(),
					list.delete_markers().iter().map(|v| (v.version_id(), v.is_latest())).collect::<Vec<_>>()
				));
			}
			let rows=f.state.pool.get().await.unwrap().query("SELECT jsonb_build_object('kind',o.kind,'state',o.state,'context',o.policy_context,'phase',m.request_phase,'receipt',m.native_result) FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2",&[&bucket,&key.as_bytes()]).await.unwrap();
			let facts: Vec<serde_json::Value> = rows.iter().map(|r| r.get(0)).collect();
			diag.push_str(&format!(" facts={facts:?}"));
		}
		if let Ok(marker) = marker {
			current_copies(&f, bucket, key).await;
			let exact = sdk.get_object().bucket(bucket.to_string()).key(key).version_id("null").send().await;
			diag.push_str(&format!(
				" exact_status={:?}",
				exact.as_ref().err().and_then(|e| e.raw_response().map(|r| r.status().as_u16()))
			));
			marker_ok = marker.version_id() == Some("null")
				&& marker.delete_marker() == Some(true)
				&& exact.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 405));
			if sdk.delete_object().bucket(bucket.to_string()).key(key).version_id("null").send().await.is_ok() {
				let got = sdk.get_object().bucket(bucket.to_string()).key(key).send().await;
				revealed = match got {
					Ok(output) => output.version_id() == old.version_id() && output.body.collect().await.unwrap().into_bytes().as_ref() == b"old-uuid",
					Err(_) => false,
				};
			}
		}
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(removed.is_ok(), "known suspended null must have an exact native mapping");
	assert!(marker_ok, "Suspended ordinary DELETE must publish the null delete marker: {diag}");
	assert!(revealed, "deleting that marker must reveal the retained immutable version");
}
