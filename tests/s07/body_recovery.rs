use super::{control::control, data, support::Fixture, versioned};
use futures_util::StreamExt;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn t07_concurrent_expired_body_after_process_loss_is_failed_and_its_mpus_are_aborted() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "expired-versioned-body";
	for route in ["A", "B"] {
		assert_eq!(
			control(
				"fault",
				json!({"route":route,"fault":{"kind":"barrier","barrier":"body-part","method":"PUT","queryKey":"partNumber"}})
			)
			.await,
			200
		);
	}
	let writer = sdk.clone();
	let (sender, receiver) = tokio::sync::mpsc::channel::<bytes::Bytes>(2);
	let stream = futures_util::stream::unfold(receiver, |mut receiver| async {
		receiver
			.recv()
			.await
			.map(|bytes| (Ok::<_, std::io::Error>(hyper::body::Frame::data(bytes)), receiver))
	});
	let body = aws_sdk_s3::primitives::ByteStream::from_body_1_x(http_body_util::StreamBody::new(stream.fuse()));
	let writing = tokio::spawn(async move {
		writer
			.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.content_length(2 * 1048576)
			.body(body)
			.send()
			.await
	});
	sender.send(bytes::Bytes::from(vec![83; 1048576])).await.unwrap();
	for route in ["A", "B"] {
		assert_eq!(control("barrier/wait", json!({"route":route,"barrier":"body-part"})).await, 200);
	}
	let uploading: i64 = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT count(*) FROM object_body_lease b JOIN operation o ON o.id=b.operation_id WHERE o.bucket_id=$1 AND b.state='uploading'",
			&[&bucket],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(uploading, 1, "the input stream has not reached EOF or finalization");
	for index in [0, 1] {
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	}
	drop(sender);
	let rejected = writing.await.unwrap().is_err();
	for route in ["A", "B"] {
		assert_eq!(control("barrier/release", json!({"route":route,"barrier":"body-part"})).await, 200);
		assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
	}
	let db = f.state.pool.get().await.unwrap();
	db.execute(
		"UPDATE object_body_lease b SET expires_at=clock_timestamp() FROM operation o WHERE o.id=b.operation_id AND o.bucket_id=$1",
		&[&bucket],
	)
	.await
	.unwrap();
	db.execute(
		"UPDATE mutation_attempt m SET worker_lease_until=clock_timestamp() FROM operation o WHERE o.id=m.operation_id AND o.bucket_id=$1",
		&[&bucket],
	)
	.await
	.unwrap();
	drop(db);
	for index in [0, 1] {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	let recovered = tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			let done: bool = f.state.pool.get().await.unwrap().query_one(
				"SELECT EXISTS(SELECT 1 FROM object_body_lease b JOIN operation o ON o.id=b.operation_id WHERE o.bucket_id=$1 AND b.state='failed' AND o.state='failed') AND NOT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND m.request_phase NOT IN ('aborted','rejected','completed')) AND NOT EXISTS(SELECT 1 FROM object_head WHERE bucket_id=$1)", &[&bucket]).await.unwrap().get(0);
			if done { break; }
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	}).await.is_ok();
	let mut clean = true;
	for (_, source) in &sources {
		clean &= source
			.client
			.list_multipart_uploads()
			.bucket(&source.descriptor.bucket)
			.send()
			.await
			.unwrap()
			.uploads()
			.is_empty();
		clean &= source
			.client
			.list_object_versions()
			.bucket(&source.descriptor.bucket)
			.send()
			.await
			.unwrap()
			.versions()
			.is_empty();
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(rejected, "neither staged bytes nor an unfinished MPU is an object ACK");
	assert!(recovered, "expired body and its logical operation must reach a terminal state after restart");
	assert!(clean, "known native uploads must be aborted without publishing a version");
}

#[tokio::test]
async fn t07_concurrent_revoked_key_cannot_finalize_a_buffered_versioned_body() {
	revoke(false).await;
}

#[tokio::test]
async fn t07_concurrent_revoked_key_cannot_finalize_a_staged_versioned_body() {
	revoke(true).await;
}

async fn revoke(large: bool) {
	use aws_sdk_s3::error::ProvideErrorMetadata;

	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "revoke-during-body";
	let size = if large { 2 * 1048576 } else { 524288 };
	let (sender, receiver) = tokio::sync::mpsc::channel::<bytes::Bytes>(2);
	let stream = futures_util::stream::unfold(receiver, |mut receiver| async {
		receiver
			.recv()
			.await
			.map(|bytes| (Ok::<_, std::io::Error>(hyper::body::Frame::data(bytes)), receiver))
	});
	let body = aws_sdk_s3::primitives::ByteStream::from_body_1_x(http_body_util::StreamBody::new(stream.fuse()));
	let writing = tokio::spawn(async move {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.content_length(size as i64)
			.body(body)
			.send()
			.await
	});
	sender.send(bytes::Bytes::from(vec![29; size / 2])).await.unwrap();
	tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			let uploading: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM object_body_lease b JOIN operation o ON o.id=b.operation_id WHERE o.bucket_id=$1 AND b.state='uploading')",
					&[&bucket],
				)
				.await
				.unwrap()
				.get(0);
			if uploading {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();

	let admin = f.login().await;
	let removed = f
		.call(
			"DELETE",
			&format!("/keys/{}", keys["key"]["id"].as_str().unwrap()),
			json!({}),
			&admin,
			keys["key"]["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(removed.status, 204);
	sender.send(bytes::Bytes::from(vec![29; size / 2])).await.unwrap();
	drop(sender);
	let response = writing.await.unwrap();
	let code = response.as_ref().err().and_then(|e| e.code()).map(str::to_owned);
	let published: bool = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT EXISTS(SELECT 1 FROM object_head WHERE bucket_id=$1)", &[&bucket])
		.await
		.unwrap()
		.get(0);
	let mut native_published = false;
	for (_, source) in &sources {
		native_published |= !source
			.client
			.list_object_versions()
			.bucket(&source.descriptor.bucket)
			.send()
			.await
			.unwrap()
			.versions()
			.is_empty();
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(
		code.as_deref(),
		Some("AccessDenied"),
		"revocation before finalization must reject the in-flight write"
	);
	assert!(
		!published && !native_published,
		"no logical or native version may be published after the pre-finalization revocation"
	);
}
