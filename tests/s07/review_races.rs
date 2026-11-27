use super::{data, support::Fixture, versioned};
use aws_sdk_s3::error::ProvideErrorMetadata;
use futures_util::StreamExt;
use serde_json::json;
use std::time::Duration;

async fn registry_wait(f: &Fixture) {
	let reached = tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			let waiting: bool = f.state.pool.get().await.unwrap().query_one(
				"SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE 'SELECT e.source_id,e.feature,e.operation,e.evidence_level FROM capability_evidence%')", &[]
			).await.unwrap().get(0);
			if waiting { break; }
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	}).await;
	if reached.is_err() {
		let rows = f.owner.get().await.unwrap().query(
			"SELECT usename,application_name,wait_event_type,wait_event,left(query,160) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'", &[]
		).await.unwrap();
		let waiters: Vec<_> = rows
			.iter()
			.map(|r| {
				(
					r.get::<_, Option<String>>(0),
					r.get::<_, String>(1),
					r.get::<_, Option<String>>(2),
					r.get::<_, Option<String>>(3),
					r.get::<_, String>(4),
				)
			})
			.collect();
		panic!("DELETE did not reach the expected registry barrier; lock waiters={waiters:?}");
	}
}

#[tokio::test]
async fn t07_review_exact_null_delete_cannot_use_a_target_replaced_before_prepare() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	Box::pin(versioned::suspend(&f, bucket, &sources)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "null-before-prepare";
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.if_none_match("*")
		.body(b"old-null".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let (sender, receiver) = tokio::sync::mpsc::channel::<bytes::Bytes>(2);
	let stream = futures_util::stream::unfold(receiver, |mut receiver| async {
		receiver
			.recv()
			.await
			.map(|bytes| (Ok::<_, std::io::Error>(hyper::body::Frame::data(bytes)), receiver))
	});
	let body = aws_sdk_s3::primitives::ByteStream::from_body_1_x(http_body_util::StreamBody::new(stream.fuse()));
	let writer = sdk.clone();
	let writing = tokio::spawn(async move {
		writer
			.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.content_length(524288)
			.body(body)
			.send()
			.await
	});
	sender.send(bytes::Bytes::from(vec![73; 262144])).await.unwrap();
	tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			let prepared: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM operation WHERE bucket_id=$1 AND state='prepared' AND kind='put')",
					&[&bucket],
				)
				.await
				.unwrap()
				.get(0);
			if prepared {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();

	let mut owner = f.owner.get().await.unwrap();
	let gate = owner.transaction().await.unwrap();
	assert!(
		!gate
			.query(
				"SELECT source_id FROM capability_evidence WHERE source_id=$1 AND operation='PutObject' AND feature='if_none_match' FOR UPDATE",
				&[&sources[0].0]
			)
			.await
			.unwrap()
			.is_empty()
	);
	let deleter = sdk.clone();
	let deleting = tokio::spawn(async move { deleter.delete_object().bucket(bucket.to_string()).key(key).version_id("null").send().await });
	registry_wait(&f).await;
	sender.send(bytes::Bytes::from(vec![73; 262144])).await.unwrap();
	drop(sender);
	let written = tokio::time::timeout(Duration::from_secs(5), writing).await.unwrap().unwrap().is_ok();
	versioned::settled(&f, bucket).await;
	gate.commit().await.unwrap();
	drop(owner);
	let code = deleting.await.unwrap().err().and_then(|e| e.code().map(str::to_owned));
	let mut survived = true;
	for (_, source) in &sources {
		survived &= match source
			.client
			.get_object()
			.bucket(&source.descriptor.bucket)
			.key(key)
			.version_id("null")
			.send()
			.await
		{
			Ok(r) => r.body.collect().await.unwrap().into_bytes().as_ref() == vec![73; 524288],
			Err(_) => false,
		};
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(written, "the replacement PUT must complete while the earlier DELETE waits before prepare");
	assert_eq!(code.as_deref(), Some("OperationAborted"));
	assert!(survived, "a stale null selector must not physically delete a newer acknowledged payload");
}

#[tokio::test]
async fn t07_review_ordinary_delete_rechecks_revoke_before_dispatch() {
	revoke_delete(false).await;
}

#[tokio::test]
async fn t07_review_exact_delete_rechecks_revoke_before_dispatch() {
	revoke_delete(true).await;
}

async fn revoke_delete(exact: bool) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "revoke-before-delete";
	let old = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.if_none_match("*")
		.body(b"must-survive".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let mut owner = f.owner.get().await.unwrap();
	let gate = owner.transaction().await.unwrap();
	gate.query(
		"SELECT source_id FROM capability_evidence WHERE source_id=$1 AND operation='PutObject' AND feature='if_none_match' FOR UPDATE",
		&[&sources[0].0],
	)
	.await
	.unwrap();
	let deleting = tokio::spawn(async move {
		sdk.delete_object()
			.bucket(bucket.to_string())
			.key(key)
			.set_version_id(exact.then(|| old.version_id().unwrap().to_owned()))
			.send()
			.await
	});
	registry_wait(&f).await;
	let admin = f.login().await;
	let revoked = f
		.call(
			"DELETE",
			&format!("/keys/{}", keys["key"]["id"].as_str().unwrap()),
			json!({}),
			&admin,
			keys["key"]["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(revoked.status, 204);
	gate.commit().await.unwrap();
	drop(owner);
	let code = deleting.await.unwrap().err().and_then(|e| e.code().map(str::to_owned));
	let mut survived = true;
	for (_, source) in &sources {
		survived &= source.client.get_object().bucket(&source.descriptor.bucket).key(key).send().await.is_ok();
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(code.as_deref(), Some("AccessDenied"));
	assert!(
		survived,
		"a revoke committed before dispatch must prevent both ordinary and exact native DELETE"
	);
}
