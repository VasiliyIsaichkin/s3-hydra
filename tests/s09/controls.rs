use super::{control::control, reconcile, support::Fixture, versioned};
use serde_json::{Value, json};
use uuid::Uuid;

async fn mode(f: &Fixture, bucket: Uuid, source: Uuid, enabled: bool) {
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources/{source}");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	f.expect("PATCH", &path, json!({"observeExternal":enabled}), &admin, old.body["revision"].as_str(), 200)
		.await;
}

#[tokio::test]
async fn t09_off_on_uses_a_new_baseline_and_restart_does_not_import_off_history() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let (source, native) = &sources[0];
	let source = *source;
	reconcile(&f, bucket, source).await;
	mode(&f, bucket, source, false).await;
	let key = Uuid::new_v4().to_string();
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.body(b"during-off".to_vec().into())
		.send()
		.await
		.unwrap();
	mode(&f, bucket, source, true).await;
	reconcile(&f, bucket, source).await;
	super::support::lifecycle::control("stop").await;
	super::support::lifecycle::control("restart").await;
	reconcile(&f, bucket, source).await;
	let db = f.state.pool.get().await.unwrap();
	assert_eq!(
		db.query_one(
			"SELECT count(*) FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		0
	);
	assert_eq!(
		db.query_one(
			"SELECT candidate_state FROM observed_object WHERE source_id=$1 AND key_bytes=$2 AND observation_generation=2",
			&[&source, &key.as_bytes()]
		)
		.await
		.unwrap()
		.get::<_, String>(0),
		"baseline"
	);
	drop(db);
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.body(b"after-new-baseline".to_vec().into())
		.send()
		.await
		.unwrap();
	reconcile(&f, bucket, source).await;
	assert_eq!(
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM object_revision WHERE bucket_id=$1 AND key_bytes=$2",
				&[&bucket, &key.as_bytes()]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	versioned::cleanup(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_diagnostic_ownership_is_exact_and_excludes_active_probe_objects() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let (source, native) = &sources[0];
	let source = *source;
	reconcile(&f, bucket, source).await;
	let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), source, 0, 0).await.unwrap();
	let mut probe = s3_hydra::sources::probe::Probe {
		native,
		journal: &journal,
		evidence: Vec::new(),
	};
	let key = probe.key().await.unwrap();
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.body(b"owned-diagnostic".to_vec().into())
		.send()
		.await
		.unwrap();
	reconcile(&f, bucket, source).await;
	let count = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT count(*) FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap()
		.get::<_, i64>(0);
	probe.cleanup().await.unwrap();
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(count, 0, "own active probe is excluded by exact source/key journal, never a reserved prefix");
}

#[tokio::test]
async fn t09_stale_list_omission_requires_independent_absence_and_denial_is_not_delete() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let (source, native) = &sources[0];
	let source = *source;
	let key = Uuid::new_v4().to_string();
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.body(b"still-present".to_vec().into())
		.send()
		.await
		.unwrap();
	reconcile(&f, bucket, source).await;
	for denied in [false, true] {
		native
			.client
			.list_objects_v2()
			.bucket(&native.descriptor.bucket)
			.prefix("impossible-empty-prefix")
			.send()
			.await
			.unwrap();
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"stale-list","method":"GET","queryKey":"list-type"}})
			)
			.await,
			200
		);
		reconcile(&f, bucket, source).await;
		if denied {
			assert_eq!(
				control(
					"fault",
					json!({"route":"A","fault":{"kind":"status","status":403,"method":"GET","path":format!("/{}/{key}",native.descriptor.bucket)}})
				)
				.await,
				200
			);
			let db = f.state.pool.get().await.unwrap();
			// A durable missing candidate from the last completed scan is retried
			// without another LIST. The point denial must actually be consumed.
			db.execute(
				"UPDATE observed_object SET present=false,candidate_state='pending',next_verify_at=clock_timestamp(),verify_attempts=0 WHERE source_id=$1 AND key_bytes=$2",
				&[&source, &key.as_bytes()],
			)
			.await
			.unwrap();
			db.execute("UPDATE observation_checkpoint SET next_run_at=clock_timestamp() WHERE source_id=$1", &[&source])
				.await
				.unwrap();
			db.execute("SELECT pg_notify('hydra_observer','negative-control')", &[]).await.unwrap();
			drop(db);
			tokio::time::timeout(std::time::Duration::from_secs(5), async {
				loop {
					let rejected = f
						.state
						.pool
						.get()
						.await
						.unwrap()
						.query_one(
							"SELECT verify_attempts>0 AND last_error IS NOT NULL FROM observed_object WHERE source_id=$1 AND key_bytes=$2",
							&[&source, &key.as_bytes()],
						)
						.await
						.unwrap()
						.get::<_, bool>(0);
					if rejected {
						break;
					}
					tokio::time::sleep(std::time::Duration::from_millis(20)).await;
				}
			})
			.await
			.expect("actual403 must leave a durable retry, never a DELETE");
			control("fault/clear", json!({"route":"A"})).await;
		}
		assert_eq!(
			f.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT count(*) FROM object_revision WHERE bucket_id=$1 AND key_bytes=$2 AND kind='delete'",
					&[&bucket, &key.as_bytes()]
				)
				.await
				.unwrap()
				.get::<_, i64>(0),
			0
		);
	}
	native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	versioned::cleanup(&sources).await;
	f.stop().await;
}
