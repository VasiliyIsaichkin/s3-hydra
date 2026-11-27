use super::{control::tcp, data, history_repair::hold_quiet, support::Fixture, versioned, versions::current_copies};
use std::time::Duration;

#[tokio::test]
async fn t07_version_suspended_repair_does_not_replace_null_with_missing_uuid_history() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "suspended-repair";
	tcp("edge-B", false).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"old-uuid-history".to_vec().into())
		.send()
		.await
		.unwrap();
	hold_quiet(&f, bucket, sources[1].0, key).await;
	tcp("edge-B", true).await;
	data::restore_source_after_fault(&f, sources[1].0).await;
	Box::pin(versioned::suspend(&f, bucket, &sources)).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"new-null-current".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, key).await;
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE repair_job SET state='ready',blocked_reason=NULL,next_attempt_at=clock_timestamp() WHERE destination_source_id=$1 AND blocked_reason='fixture_hold'",
			&[&sources[1].0],
		)
		.await
		.unwrap();
	let blocked = tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			let blocked: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					r#"SELECT EXISTS(SELECT 1 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id
		 WHERE r.bucket_id=$1 AND j.state='blocked' AND j.blocked_reason='history_requires_enabled')"#,
					&[&bucket],
				)
				.await
				.unwrap()
				.get(0);
			if blocked {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	hold_quiet(&f, bucket, sources[1].0, key).await;
	let raw = sources[1]
		.1
		.client
		.get_object()
		.bucket(&sources[1].1.descriptor.bucket)
		.key(key)
		.version_id("null")
		.send()
		.await
		.unwrap();
	let body = raw.body.collect().await.unwrap().into_bytes();
	Box::pin(versioned::enable(&f, bucket, &sources)).await;
	let resumed=tokio::time::timeout(Duration::from_secs(8),async{loop{
		let done:bool=f.state.pool.get().await.unwrap().query_one(
			"SELECT NOT EXISTS(SELECT 1 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND j.state<>'complete') AND (SELECT count(*) FROM replica_state s JOIN object_revision r ON r.id=s.revision_id WHERE r.bucket_id=$1 AND s.state='verified')=4",
			&[&bucket],
		).await.unwrap().get(0);
		if done{break;}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.is_ok();
	let raw = sources[1]
		.1
		.client
		.get_object()
		.bucket(&sources[1].1.descriptor.bucket)
		.key(key)
		.send()
		.await
		.unwrap();
	let selected = raw.body.collect().await.unwrap().into_bytes();
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(blocked, "S3 Suspended cannot materialize missing immutable UUID history without a mode change");
	assert_eq!(
		body.as_ref(),
		b"new-null-current",
		"repair must not overwrite the physical null slot with historical bytes"
	);
	assert!(resumed, "only fresh current-generation enabled evidence may resume the blocked history repair");
	assert_eq!(
		selected.as_ref(),
		b"new-null-current",
		"history resume must restore the pre-existing null logical head as native current"
	);
}
