use super::{control::tcp, data, history_repair::hold_quiet, support::Fixture, versioned};
use aws_sdk_s3::error::ProvideErrorMetadata;

#[tokio::test]
async fn t07_review_delayed_exact_null_delete_does_not_remove_a_new_null_copy() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	Box::pin(versioned::suspend(&f, bucket, &sources)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "delayed-null-delete";
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"old-null".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	tcp("edge-B", false).await;
	sdk.delete_object().bucket(bucket.to_string()).key(key).version_id("null").send().await.unwrap();
	hold_quiet(&f, bucket, sources[1].0, key).await;
	tcp("edge-B", true).await;
	let replacement = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"new-acknowledged-null".to_vec().into())
		.send()
		.await;
	if let Err(error) = replacement {
		let facts: serde_json::Value = f.state.pool.get().await.unwrap().query_one(
			r#"SELECT jsonb_build_object('at',clock_timestamp(),
		 'lease',(SELECT jsonb_build_object('operation',l.operation_id,'phase',l.phase,'expires',l.expires_at,'token',l.token) FROM object_lease l WHERE l.bucket_id=$1 AND l.key_bytes=$2),
		 'head',(SELECT h.head_revision_id FROM object_head h WHERE h.bucket_id=$1 AND h.key_bytes=$2),
		 'operations',(SELECT jsonb_agg(jsonb_build_object('id',o.id,'kind',o.kind,'state',o.state,'parents',o.expected_parents,'revision',o.result_revision_id,'updated',o.updated_at)) FROM operation o WHERE o.bucket_id=$1 AND o.key_bytes=$2),
		 'attempts',(SELECT jsonb_agg(jsonb_build_object('operation',o.id,'source',m.source_id,'phase',m.request_phase,'authorized',m.completion_authorized,'verification',m.verification_state,'error',m.native_result->>'error','updated',m.updated_at)) FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2),
		 'jobs',(SELECT jsonb_agg(jsonb_build_object('kind',j.kind,'state',j.state,'reason',j.blocked_reason,'source',j.destination_source_id,'owner',j.lease_owner,'until',j.lease_until)) FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND r.key_bytes=$2))"#,
			&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
		panic!(
			"new null PUT failed: {}; null_delete_conflict_state={facts}",
			error.code().unwrap_or("Transport")
		);
	}
	super::versions::current_copies(&f, bucket, key).await;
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
	versioned::settled(&f, bucket).await;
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
			Ok(r) => r.body.collect().await.unwrap().into_bytes().as_ref() == b"new-acknowledged-null",
			Err(_) => false,
		};
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(
		survived,
		"the delayed obligation targets an old null revision, not the current physical null slot"
	);
}
