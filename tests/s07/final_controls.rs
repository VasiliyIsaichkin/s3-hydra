use super::{copy_scope::limited_key, data, support::Fixture, versioned};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::types::{Delete, ObjectIdentifier, ObjectLockLegalHold, ObjectLockLegalHoldStatus, ObjectLockRetention, ObjectLockRetentionMode};
use std::time::Duration;

#[tokio::test]
async fn t07_final_mixed_batch_checks_each_items_version_scope() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let full = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &full, bucket);
	let mut versions = Vec::new();
	for key in ["allowed-current", "forbidden-version"] {
		versions.push(
			sdk.put_object()
				.bucket(bucket.to_string())
				.key(key)
				.body(b"retained".to_vec().into())
				.send()
				.await
				.unwrap()
				.version_id
				.unwrap(),
		);
		versioned::settled(&f, bucket).await;
	}
	let limited = limited_key(&f, bucket, &["delete_object"]).await;
	let client = data::lb_client(&f, &limited, bucket);
	let result = client
		.delete_objects()
		.bucket(bucket.to_string())
		.delete(
			Delete::builder()
				.objects(ObjectIdentifier::builder().key("allowed-current").build().unwrap())
				.objects(ObjectIdentifier::builder().key("forbidden-version").version_id(&versions[1]).build().unwrap())
				.build()
				.unwrap(),
		)
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let old = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key("forbidden-version")
		.version_id(&versions[1])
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
	assert_eq!(result.deleted().len(), 1);
	assert_eq!(result.deleted()[0].key(), Some("allowed-current"));
	assert_eq!(result.errors().len(), 1);
	assert_eq!(result.errors()[0].key(), Some("forbidden-version"));
	assert_eq!(result.errors()[0].version_id(), Some(versions[1].as_str()));
	assert_eq!(result.errors()[0].code(), Some("AccessDenied"));
	assert_eq!(old.as_ref(), b"retained");
}

#[tokio::test]
async fn t07_final_native_legal_hold_is_not_bypassed_and_deletion_resumes_after_release() {
	Box::pin(protected(false)).await;
}

#[tokio::test]
async fn t07_final_native_retention_is_not_bypassed_and_deletion_resumes_after_expiry() {
	Box::pin(protected(true)).await;
}

async fn protected(retention: bool) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::protected_sources(&f, bucket)).await;
	let full = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &full, bucket);
	let key = "native-legal-hold";
	let put = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(key)
		.body(b"protected".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	let id: String = f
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
	let source = &sources[1].1;
	let expires = time::OffsetDateTime::now_utc().unix_timestamp() + 20;
	if retention {
		source
			.client
			.put_object_retention()
			.bucket(&source.descriptor.bucket)
			.key(key)
			.version_id(&id)
			.retention(
				ObjectLockRetention::builder()
					.mode(ObjectLockRetentionMode::Governance)
					.retain_until_date(aws_sdk_s3::primitives::DateTime::from_secs(expires))
					.build(),
			)
			.send()
			.await
			.unwrap();
	} else {
		source
			.client
			.put_object_legal_hold()
			.bucket(&source.descriptor.bucket)
			.key(key)
			.version_id(&id)
			.legal_hold(ObjectLockLegalHold::builder().status(ObjectLockLegalHoldStatus::On).build())
			.send()
			.await
			.unwrap();
	}
	let hold_status = if retention {
		None
	} else {
		let hold = source
			.client
			.get_object_legal_hold()
			.bucket(&source.descriptor.bucket)
			.key(key)
			.version_id(&id)
			.send()
			.await
			.unwrap();
		hold.legal_hold().and_then(|h| h.status()).map(|s| s.as_str().to_owned())
	};
	let retained = if retention {
		let actual = source
			.client
			.get_object_retention()
			.bucket(&source.descriptor.bucket)
			.key(key)
			.version_id(&id)
			.send()
			.await
			.unwrap();
		actual
			.retention()
			.is_some_and(|r| r.mode().is_some_and(|m| m.as_str() == "GOVERNANCE") && r.retain_until_date().is_some_and(|t| t.secs() == expires))
	} else {
		false
	};
	let control = source
		.client
		.delete_object()
		.bucket(&source.descriptor.bucket)
		.key(key)
		.version_id(&id)
		.send()
		.await
		.err();
	let control_status = control.as_ref().and_then(|e| e.raw_response().map(|r| r.status().as_u16()));
	let control_code = control.as_ref().and_then(|e| e.code()).map(str::to_owned);
	let control_denied = matches!(control_status, Some(400 | 403)) && (retained || hold_status.as_deref() == Some("ON"));
	let ack = sdk
		.delete_object()
		.bucket(bucket.to_string())
		.key(key)
		.version_id(put.version_id().unwrap())
		.send()
		.await
		.is_ok();
	let blocked = tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			let yes: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM repair_job WHERE destination_source_id=$1 AND state='blocked' AND blocked_reason='protection')",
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
	let intact = source
		.client
		.get_object()
		.bucket(&source.descriptor.bucket)
		.key(key)
		.version_id(&id)
		.send()
		.await
		.is_ok();
	// Explicit fixture teardown, never a product cleanup bypass or a probe mutation.
	if retention {
		while time::OffsetDateTime::now_utc().unix_timestamp() <= expires {
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
	} else {
		source
			.client
			.put_object_legal_hold()
			.bucket(&source.descriptor.bucket)
			.key(key)
			.version_id(&id)
			.legal_hold(ObjectLockLegalHold::builder().status(ObjectLockLegalHoldStatus::Off).build())
			.send()
			.await
			.unwrap();
	}
	if blocked {
		let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), sources[1].0, 0, 0)
			.await
			.unwrap();
		let mut probe = s3_hydra::sources::probe::Probe {
			native: source,
			journal: &journal,
			evidence: Vec::new(),
		};
		let checked = probe.matrix().await;
		let cleaned = probe.cleanup().await;
		checked.unwrap();
		cleaned.unwrap();
		versioned::settled(&f, bucket).await;
	}
	let absent = source
		.client
		.get_object()
		.bucket(&source.descriptor.bucket)
		.key(key)
		.version_id(&id)
		.send()
		.await
		.is_err();
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(
		control_denied,
		"the fixture itself must enforce legal hold; held={hold_status:?},status={control_status:?},code={control_code:?}"
	);
	assert!(
		ack && blocked && intact,
		"only the allowed copy can ACK; the held copy and deletion obligation must survive"
	);
	assert!(
		absent,
		"after explicit hold release and fresh exact-delete evidence the original obligation must finish"
	);
}
