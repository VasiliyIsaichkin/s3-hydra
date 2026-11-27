use super::{control::control, data, support::Fixture, versioned, versions::current_copies};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn t07_missing_history_never_falls_back_to_another_logical_version() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "missing-history";
	let old = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"old-payload".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, key).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"new-payload".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let mappings = f.state.pool.get().await.unwrap().query(
		"SELECT s.source_id,s.native_version_id FROM object_version v JOIN replica_state s ON s.revision_id=v.revision_id WHERE v.bucket_id=$1 AND v.wire_version_id=$2", &[&bucket, &old.version_id().unwrap()]
	).await.unwrap();
	for mapping in mappings {
		let source = &sources.iter().find(|s| s.0 == mapping.get::<_, uuid::Uuid>(0)).unwrap().1;
		source
			.client
			.delete_object()
			.bucket(&source.descriptor.bucket)
			.key(key)
			.version_id(mapping.get::<_, String>(1))
			.send()
			.await
			.unwrap();
	}
	let got = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(key)
		.version_id(old.version_id().unwrap())
		.send()
		.await;
	let head = sdk
		.head_object()
		.bucket(bucket.to_string())
		.key(key)
		.version_id(old.version_id().unwrap())
		.send()
		.await;
	let get_code = got.err().and_then(|e| e.code().map(str::to_owned));
	let head_status = head.err().and_then(|e| e.raw_response().map(|r| r.status().as_u16()));
	let current = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(key)
		.send()
		.await
		.unwrap()
		.body
		.collect()
		.await
		.unwrap()
		.into_bytes();
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(get_code.as_deref(), Some("ServiceUnavailable"));
	assert_eq!(head_status, Some(503));
	assert_eq!(current.as_ref(), b"new-payload");
}

#[tokio::test]
async fn t07_delete_permission_denial_blocks_only_its_replica() {
	denied(false).await;
}

#[tokio::test]
async fn t07_delete_exact_permission_denial_blocks_only_its_replica() {
	denied(true).await;
}

#[tokio::test]
async fn t07_delete_both_sources_forbidden_returns_access_denied_without_tombstone() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "both-denied";
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"survives".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	for (route, (_, source)) in ["A", "B"].into_iter().zip(&sources) {
		assert_eq!(
			control(
				"fault",
				json!({"route":route,"fault":{"kind":"status","status":403,"method":"DELETE","path":format!("/{}/{key}",source.descriptor.bucket)}})
			)
			.await,
			200
		);
	}
	let result = sdk.delete_object().bucket(bucket.to_string()).key(key).send().await;
	let code = result.err().and_then(|e| e.code().map(str::to_owned));
	let live: bool = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT state='live' FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap()
		.get(0);
	for route in ["A", "B"] {
		control("fault/clear", json!({"route":route})).await;
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(code.as_deref(), Some("AccessDenied"));
	assert!(live, "no native deletion means no successful logical tombstone");
}

async fn denied(exact: bool) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "protected-delete";
	let put = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"retained-on-B".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"status","status":403,"method":"DELETE","path":format!("/{}/{key}",sources[1].1.descriptor.bucket)}})
		)
		.await,
		200
	);
	let deleted = sdk
		.delete_object()
		.bucket(bucket.to_string())
		.key(key)
		.set_version_id(exact.then(|| put.version_id().unwrap().to_owned()))
		.send()
		.await
		.is_ok();
	let db = f.state.pool.get().await.unwrap();
	let blocked = tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			let yes: bool = db
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM repair_job WHERE destination_source_id=$1 AND state='blocked' AND blocked_reason='permissions')",
					&[&sources[1].0],
				)
				.await
				.unwrap()
				.get(0);
			if yes {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	assert_eq!(control("fault/clear", json!({"route":"B"})).await, 200);
	let preserved = sources[1]
		.1
		.client
		.get_object()
		.bucket(&sources[1].1.descriptor.bucket)
		.key(key)
		.send()
		.await
		.is_ok();
	if blocked {
		let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), sources[1].0, 0, 0)
			.await
			.unwrap();
		let mut probe = s3_hydra::sources::probe::Probe {
			native: &sources[1].1,
			journal: &journal,
			evidence: Vec::new(),
		};
		let checked = probe.matrix().await;
		let cleaned = probe.cleanup().await;
		checked.unwrap();
		cleaned.unwrap();
		versioned::settled(&f, bucket).await;
	}
	drop(db);
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(deleted, "one completed native delete and PG commit permit ACK while another replica is denied");
	assert!(blocked, "a definitive 403 must block the failed destination instead of automatically retrying");
	assert!(preserved, "failed native delete must leave the protected payload intact");
}
