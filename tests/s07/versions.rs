use super::{data, support::Fixture, versioned};
use aws_sdk_s3::error::ProvideErrorMetadata;
use std::time::Duration;
use uuid::Uuid;

pub(super) async fn current_copies(f: &Fixture, bucket: Uuid, key: &str) {
	tokio::time::timeout(Duration::from_secs(8),async {loop {
		let n:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
		if n==2{break;}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
}

#[tokio::test]
async fn t07_version_put_requires_history_before_native_writes() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t07-blocked-history-{}", Uuid::new_v4());
	f.state.pool.get().await.unwrap().execute(
		"UPDATE capability_evidence SET state='unsupported',reason='Local metadata negative control' WHERE source_id=$1 AND feature='history' AND operation='Versioning'",
		&[&sources[1].0],
	).await.unwrap();
	let result = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"must-not-write".to_vec().into())
		.send()
		.await;
	let code = result.err().and_then(|e| e.code().map(str::to_owned));
	let mut absent = true;
	for (_, native) in &sources {
		absent &= native
			.client
			.head_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404));
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(code.as_deref(), Some("NotImplemented"));
	assert!(absent, "failed common history admission must precede native mutation");
}

#[tokio::test]
async fn t07_version_read_obeys_common_history_capability_instead_of_using_only_one_source() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t07-common-history-{}", Uuid::new_v4());
	let put = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"history-common".to_vec().into())
		.send()
		.await
		.unwrap();
	current_copies(&f, bucket, &key).await;
	// Deliberate metadata control, not a statement that MinIO lacks this API.
	f.state.pool.get().await.unwrap().execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,limits,evidence_level,verified_at,probe_version,reason) VALUES($1,0,0,'Versioning','history','unsupported','{}','functional_positive_negative',clock_timestamp(),'local-negative-control','Injected capability state; no provider compatibility claim') ON CONFLICT(source_id,config_generation,credential_generation,feature,operation,evidence_level) DO UPDATE SET state='unsupported',reason=excluded.reason,verified_at=excluded.verified_at",&[&sources[1].0]).await.unwrap();
	let got = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(&key)
		.version_id(put.version_id().unwrap())
		.send()
		.await;
	let code = got.err().and_then(|e| e.code().map(str::to_owned));
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(
		code.as_deref(),
		Some("NotImplemented"),
		"a valid A copy cannot widen the virtual bucket beyond common history support"
	);
}

#[tokio::test]
async fn t07_version_read_selects_the_requested_logical_history_and_preserves_headers() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t07-history-{}", Uuid::new_v4());
	let first = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"first-history".to_vec().into())
		.send()
		.await
		.unwrap();
	let v1 = first.version_id().unwrap().to_owned();
	current_copies(&f, bucket, &key).await;
	let second = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"second-history".to_vec().into())
		.send()
		.await
		.unwrap();
	let v2 = second.version_id().unwrap().to_owned();
	current_copies(&f, bucket, &key).await;
	let got = sdk.get_object().bucket(bucket.to_string()).key(&key).version_id(&v1).send().await;
	let (body, returned_version) = match got {
		Ok(got) => {
			let version = got.version_id().map(str::to_owned);
			(got.body.collect().await.ok().map(|v| v.into_bytes()), version)
		}
		Err(_) => (None, None),
	};
	let head = sdk.head_object().bucket(bucket.to_string()).key(&key).version_id(&v1).send().await;
	let head_version = head.as_ref().ok().and_then(|h| h.version_id()).map(str::to_owned);
	let current = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	let current_version = current.version_id().map(str::to_owned);
	assert_eq!(current.body.collect().await.unwrap().into_bytes().as_ref(), b"second-history");
	let absent = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(&key)
		.version_id(Uuid::new_v4().to_string())
		.send()
		.await
		.unwrap_err();
	let absent_code = absent.code().map(str::to_owned);
	for (id, native) in &sources {
		let mapped: String = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT native_version_id FROM replica_state WHERE source_id=$1 AND logical_version_id=$2",
				&[&id, &Uuid::parse_str(&v1).unwrap()],
			)
			.await
			.unwrap()
			.get(0);
		let old = native
			.client
			.get_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.version_id(mapped)
			.send()
			.await
			.unwrap();
		assert_eq!(old.body.collect().await.unwrap().into_bytes().as_ref(), b"first-history");
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_ne!(v1, v2);
	assert_eq!(
		body.as_deref(),
		Some(b"first-history".as_slice()),
		"versioned GET must not return the current payload or NotImplemented"
	);
	assert_eq!(returned_version, Some(v1.clone()));
	assert_eq!(head_version, Some(v1));
	assert_eq!(current_version, Some(v2));
	assert_eq!(absent_code.as_deref(), Some("NoSuchVersion"));
}
