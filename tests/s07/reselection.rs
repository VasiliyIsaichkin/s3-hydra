use super::{control::tcp, data, history_repair::hold_quiet, support::Fixture, versioned, versions::current_copies};
use std::time::Duration;

#[tokio::test]
async fn t07_version_history_repair_reselects_native_current_and_deletes_all_its_materializations() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "history-reselection";
	tcp("edge-B", false).await;
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"missing-old".to_vec().into())
		.send()
		.await
		.unwrap();
	hold_quiet(&f, bucket, sources[1].0, key).await;
	tcp("edge-B", true).await;
	data::restore_source_after_fault(&f, sources[1].0).await;
	let current = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.metadata("selected", "current")
		.body(b"already-current".to_vec().into())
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
	let restored = tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			let copies: i64 = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT count(*) FROM replica_state s JOIN object_revision r ON r.id=s.revision_id WHERE r.bucket_id=$1 AND s.state='verified'",
					&[&bucket],
				)
				.await
				.unwrap()
				.get(0);
			if copies == 4 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	let reselected = tokio::time::timeout(Duration::from_secs(8), async {
		loop {
			let raw = sources[1]
				.1
				.client
				.get_object()
				.bucket(&sources[1].1.descriptor.bucket)
				.key(key)
				.send()
				.await
				.unwrap();
			let metadata = raw.metadata().and_then(|m| m.get("selected")).map(String::as_str) == Some("current");
			if raw.body.collect().await.unwrap().into_bytes().as_ref() == b"already-current" && metadata {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	let logical = sdk.list_object_versions().bucket(bucket.to_string()).send().await.unwrap();
	let mut removed_all = false;
	let mut alias_read = false;
	if restored && reselected {
		let settled = tokio::time::timeout(Duration::from_secs(8), async {
			loop {
				let quiet: bool = f
					.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						r#"SELECT NOT EXISTS(SELECT 1 FROM repair_job j
			 JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND j.state<>'complete')
			 AND NOT EXISTS(SELECT 1 FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1
			 AND m.request_phase IN ('publish_armed','publish_dispatched','native_completed'))"#,
						&[&bucket],
					)
					.await
					.unwrap()
					.get(0);
				if quiet {
					break;
				}
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await;
		if settled.is_err() {
			let db = f.state.pool.get().await.unwrap();
			let rows = db
				.query(
					r#"SELECT jsonb_build_object('jobKind',j.kind,'jobState',j.state,'reason',j.blocked_reason,
			 'opState',o.state,'phase',m.request_phase,'verified',m.verification_state,
			 'facts',m.native_result->'facts','storedSize',r.bytes_count,'storedEtag',r.logical_etag,'storedProperties',r.metadata)
			 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id JOIN operation o ON o.result_revision_id=r.id
			 LEFT JOIN mutation_attempt m ON m.operation_id=o.id AND m.source_id=j.destination_source_id
			 WHERE r.bucket_id=$1 ORDER BY m.updated_at"#,
					&[&bucket],
				)
				.await
				.unwrap();
			let facts: Vec<serde_json::Value> = rows.iter().map(|r| r.get(0)).collect();
			panic!("known selection did not settle: {facts:?}");
		}
		let native: String = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT s.native_version_id FROM replica_state s JOIN object_head h ON h.head_revision_id=s.revision_id WHERE h.bucket_id=$1 AND s.source_id=$2",
				&[&bucket, &sources[1].0],
			)
			.await
			.unwrap()
			.get(0);
		sources[1]
			.1
			.client
			.delete_object()
			.bucket(&sources[1].1.descriptor.bucket)
			.key(key)
			.version_id(native)
			.send()
			.await
			.unwrap();
		tcp("edge-A", false).await;
		let got = sdk
			.get_object()
			.bucket(bucket.to_string())
			.key(key)
			.version_id(current.version_id().unwrap())
			.send()
			.await;
		let head = sdk
			.head_object()
			.bucket(bucket.to_string())
			.key(key)
			.version_id(current.version_id().unwrap())
			.send()
			.await;
		alias_read = match got {
			Ok(output) => output.body.collect().await.is_ok_and(|b| b.into_bytes().as_ref() == b"already-current") && head.is_ok(),
			Err(_) => false,
		};
		tcp("edge-A", true).await;
		sdk.delete_object()
			.bucket(bucket.to_string())
			.key(key)
			.version_id(current.version_id().unwrap())
			.send()
			.await
			.unwrap();
		removed_all = tokio::time::timeout(Duration::from_secs(8), async {
			loop {
				let raw = sources[1]
					.1
					.client
					.list_object_versions()
					.bucket(&sources[1].1.descriptor.bucket)
					.prefix(key)
					.send()
					.await
					.unwrap();
				if raw.versions().len() == 1 && raw.delete_markers().is_empty() {
					break;
				}
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.is_ok();
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(
		restored && reselected,
		"late history repair must preserve the source's ordinary current Key and properties"
	);
	assert_eq!(logical.versions().len(), 2, "native restoration must not invent a third logical version");
	assert!(
		removed_all,
		"exact logical deletion must remove every known native materialization of that version"
	);
	assert!(
		alias_read,
		"a surviving exact materialization must serve GET and HEAD when the canonical mapping and other source are unavailable"
	);
}
