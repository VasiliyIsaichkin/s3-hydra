use super::control::{control, control_json};
use super::{data, reconcile, support::Fixture, versioned};
use serde_json::{Value, json};
use uuid::Uuid;

async fn mode(f: &Fixture, bucket: Uuid, source: Uuid, observe: bool) {
	let admin = f.login().await;
	let path = format!("/buckets/{bucket}/sources/{source}");
	let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
	f.expect("PATCH", &path, json!({"observeExternal":observe}), &admin, old.body["revision"].as_str(), 200)
		.await;
}

#[tokio::test]
async fn t09_off_reports_loss_when_all_known_immutable_versions_are_proven_missing() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = Uuid::new_v4().to_string();
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"immutable-payload".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	for (source, _) in &sources {
		mode(&f, bucket, *source, false).await;
	}
	super::support::lifecycle::control("stop").await;
	for (source, native) in &sources {
		let id:String=f.state.pool.get().await.unwrap().query_one("SELECT p.native_version_id FROM object_head h JOIN replica_state p ON p.revision_id=h.head_revision_id AND p.source_id=$1 WHERE h.bucket_id=$2 AND h.key_bytes=$3", &[source,&bucket,&key.as_bytes()]).await.unwrap().get(0);
		native
			.client
			.delete_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.version_id(id)
			.send()
			.await
			.unwrap();
	}
	super::support::lifecycle::control("restart").await;
	for (source, _) in &sources {
		reconcile(&f, bucket, *source).await;
	}
	assert_eq!(
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT state FROM object_head WHERE bucket_id=$1 AND key_bytes=$2", &[&bucket, &key.as_bytes()])
			.await
			.unwrap()
			.get::<_, String>(0),
		"payload_lost"
	);
	versioned::cleanup(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_off_restores_known_bytes_metadata_and_tombstones_without_touching_unknown() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let (aid, a) = &sources[0];
	let (_, b) = &sources[1];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-authority-{}", Uuid::new_v4());
	let unknown = format!("t09-unknown-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"authoritative-photo".to_vec().into())
		.content_type("image/jpeg")
		.metadata("owner", "hydra")
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	mode(&f, bucket, *aid, false).await;
	for native in [a, b] {
		native
			.client
			.put_object()
			.bucket(&native.descriptor.bucket)
			.key(&unknown)
			.body(b"not-managed".to_vec().into())
			.send()
			.await
			.unwrap();
	}
	a.client
		.put_object()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.body(b"outside".to_vec().into())
		.content_type("text/plain")
		.metadata("owner", "external")
		.send()
		.await
		.unwrap();
	reconcile(&f, bucket, *aid).await;
	versioned::settled(&f, bucket).await;
	let raw = a.client.get_object().bucket(&a.descriptor.bucket).key(&key).send().await.unwrap();
	assert_eq!(raw.content_type(), Some("image/jpeg"));
	assert_eq!(raw.metadata().unwrap().get("owner").map(String::as_str), Some("hydra"));
	assert_eq!(raw.body.collect().await.unwrap().into_bytes().as_ref(), b"authoritative-photo");
	a.client.delete_object().bucket(&a.descriptor.bucket).key(&key).send().await.unwrap();
	reconcile(&f, bucket, *aid).await;
	versioned::settled(&f, bucket).await;
	assert!(a.client.head_object().bucket(&a.descriptor.bucket).key(&key).send().await.is_ok());
	sdk.delete_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	versioned::settled(&f, bucket).await;
	a.client
		.put_object()
		.bucket(&a.descriptor.bucket)
		.key(&key)
		.body(b"resurrection".to_vec().into())
		.send()
		.await
		.unwrap();
	reconcile(&f, bucket, *aid).await;
	versioned::settled(&f, bucket).await;
	assert_eq!(
		a.client
			.head_object()
			.bucket(&a.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.unwrap_err()
			.raw_response()
			.unwrap()
			.status()
			.as_u16(),
		404
	);
	for native in [a, b] {
		let raw = native.client.get_object().bucket(&native.descriptor.bucket).key(&unknown).send().await.unwrap();
		assert_eq!(raw.body.collect().await.unwrap().into_bytes().as_ref(), b"not-managed");
	}
	assert_eq!(
		f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
				&[&bucket, &unknown.as_bytes()]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
	versioned::cleanup(&sources).await;
	f.stop().await;
}

#[tokio::test]
async fn t09_mode_flip_cancels_unused_restore_but_retains_dispatched_result() {
	for dispatched in [false, true] {
		let f = Fixture::new().await;
		let bucket = f.bucket().await;
		let sources = versioned::sources(&f, bucket).await;
		let (aid, a) = &sources[0];
		let keys = data::own_key(&f, bucket, "read_write").await;
		let sdk = data::lb_client(&f, &keys, bucket);
		let key = format!("t09-mode-grant-{}", Uuid::new_v4());
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(&key)
			.body(b"hydra".to_vec().into())
			.send()
			.await
			.unwrap();
		versioned::settled(&f, bucket).await;
		mode(&f, bucket, *aid, false).await;
		reconcile(&f, bucket, *aid).await;
		a.client
			.put_object()
			.bucket(&a.descriptor.bucket)
			.key(&key)
			.body(b"outside".to_vec().into())
			.send()
			.await
			.unwrap();
		let barrier = if dispatched { "t09-sent-grant" } else { "t09-unused-grant" };
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"barrier","barrier":barrier,
			"method":if dispatched{"PUT"}else{"GET"},"range":"absent","path":format!("/{}/{key}",a.descriptor.bucket)}})
			)
			.await,
			200
		);
		reconcile(&f, bucket, *aid).await;
		assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
		let before = control_json("stats", json!({"route":"A"})).await;
		mode(&f, bucket, *aid, true).await;
		assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
		tokio::time::timeout(std::time::Duration::from_secs(8), async {
			loop {
				let ended: bool = f
					.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT phase='repair_finished' FROM object_lease WHERE bucket_id=$1 AND key_bytes=$2",
						&[&bucket, &key.as_bytes()],
					)
					.await
					.unwrap()
					.get(0);
				if ended {
					break;
				}
				tokio::time::sleep(std::time::Duration::from_millis(20)).await;
			}
		})
		.await
		.expect("released old owner must actually finish before checking no dispatch");
		versioned::settled(&f, bucket).await;
		let after = control_json("stats", json!({"route":"A"})).await;
		let raw = a
			.client
			.get_object()
			.bucket(&a.descriptor.bucket)
			.key(&key)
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
		if dispatched {
			assert_eq!(raw.as_ref(), b"hydra");
		} else {
			assert_eq!(
				after["watchedPaths"][format!("/{}/{key}", a.descriptor.bucket)]["PUT"],
				before["watchedPaths"][format!("/{}/{key}", a.descriptor.bucket)]["PUT"],
				"unused OFF grant cannot publish after ON"
			);
			assert_eq!(raw.as_ref(), b"outside");
		}
	}
}

#[tokio::test]
async fn t09_off_single_copy_metadata_is_repaired_and_proven_payload_loss_is_explicit() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, native) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-one-copy-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"same-bytes".to_vec().into())
		.content_type("image/jpeg")
		.metadata("owner", "hydra")
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	mode(&f, bucket, source, false).await;
	reconcile(&f, bucket, source).await;
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.body(b"same-bytes".to_vec().into())
		.content_type("text/plain")
		.metadata("owner", "outside")
		.send()
		.await
		.unwrap();
	reconcile(&f, bucket, source).await;
	tokio::time::timeout(std::time::Duration::from_secs(8), async {
		loop {
			let restored = native.client.head_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
			if restored.content_type() == Some("image/jpeg") && restored.metadata().unwrap().get("owner").map(String::as_str) == Some("hydra") {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("metadata drift does not mean that the sole payload is lost");
	versioned::settled(&f, bucket).await;
	native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	reconcile(&f, bucket, source).await;
	let db = f.state.pool.get().await.unwrap();
	let state: String = db
		.query_one("SELECT state FROM object_head WHERE bucket_id=$1 AND key_bytes=$2", &[&bucket, &key.as_bytes()])
		.await
		.unwrap()
		.get(0);
	let revisions: i64 = db
		.query_one(
			"SELECT count(*) FROM object_revision WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(state, "payload_lost");
	assert_eq!(revisions, 1, "OFF does not adopt a foreign overwrite or delete");
	drop(db);
	assert_eq!(
		sdk.get_object()
			.bucket(bucket.to_string())
			.key(&key)
			.send()
			.await
			.unwrap_err()
			.raw_response()
			.unwrap()
			.status()
			.as_u16(),
		503
	);
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.body(b"same-bytes".to_vec().into())
		.content_type("image/jpeg")
		.metadata("owner", "hydra")
		.send()
		.await
		.unwrap();
	reconcile(&f, bucket, source).await;
	let recovered = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	assert_eq!(
		recovered.body.collect().await.unwrap().into_bytes().as_ref(),
		b"same-bytes",
		"reappeared known bytes recover the existing revision after full verification"
	);
	native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	f.stop().await;
}
