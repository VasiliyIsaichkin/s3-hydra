use super::support::lifecycle;
use super::{data, support::Fixture};
use s3_hydra::sources::{Descriptor, Native};
use secrecy::SecretString;
use serde_json::{Value, json};
use uuid::Uuid;

pub async fn sources(f: &Fixture, bucket: Uuid) -> [(Uuid, Native); 2] {
	sources_inner(f, bucket, false, true, &[]).await
}

pub async fn protected_sources(f: &Fixture, bucket: Uuid) -> [(Uuid, Native); 2] {
	sources_inner(f, bucket, true, true, &[]).await
}

pub async fn unversioned_sources(f: &Fixture, bucket: Uuid) -> [(Uuid, Native); 2] {
	sources_inner(f, bucket, false, false, &[]).await
}

pub async fn unversioned_sources_seeded(f: &Fixture, bucket: Uuid, originals: &[(String, Vec<u8>)]) -> [(Uuid, Native); 2] {
	assert_eq!(originals.len(), 2);
	sources_inner(f, bucket, false, false, originals).await
}

async fn sources_inner(f: &Fixture, bucket: Uuid, object_lock: bool, versioning: bool, originals: &[(String, Vec<u8>)]) -> [(Uuid, Native); 2] {
	let manifest_path = std::path::PathBuf::from(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap());
	let manifest: Value = serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
	let make = |route: usize| {
		Native::new(
			&Descriptor {
				endpoint: manifest["sources"][route]["origin"].as_str().unwrap().to_owned(),
				bucket: manifest["sources"][route]["bucket"].as_str().unwrap().to_owned(),
				region: "us-east-1".into(),
				path_style: true,
			},
			&std::env::var("HYDRA_DATA_SOURCE_ACCESS").unwrap(),
			SecretString::from(std::env::var("HYDRA_DATA_SOURCE_SECRET").unwrap()),
			Some(&f.state.source_trust[0].1),
		)
		.unwrap()
	};
	let (a, b) = (make(0), make(1));
	let journal_path = manifest_path.parent().unwrap().join("owned-version-buckets.json");
	let mut owned: Value = if journal_path.exists() {
		serde_json::from_slice(&std::fs::read(&journal_path).unwrap()).unwrap()
	} else {
		json!({"schemaVersion":1,"runId":manifest["runId"],"buckets":[]})
	};
	assert_eq!(owned["runId"], manifest["runId"]);
	let mut names = Vec::new();
	for (route, native) in [&a, &b].into_iter().enumerate() {
		let name = format!("hydra-v07-{}", Uuid::new_v4().simple());
		let absent = native.client.head_bucket().bucket(&name).send().await.unwrap_err();
		assert_eq!(absent.raw_response().map(|r| r.status().as_u16()), Some(404));
		owned["buckets"]
			.as_array_mut()
			.unwrap()
			.push(json!({"bucket":name,"endpoint":native.descriptor.endpoint,"created":false,"objectLock":object_lock}));
		std::fs::write(&journal_path, serde_json::to_vec_pretty(&owned).unwrap()).unwrap();
		native
			.client
			.create_bucket()
			.bucket(&name)
			.set_object_lock_enabled_for_bucket(object_lock.then_some(true))
			.send()
			.await
			.unwrap();
		if let Some((key, bytes)) = originals.get(1 - route) {
			native
				.client
				.put_object()
				.bucket(&name)
				.key(key)
				.metadata("user-field", "original")
				.content_type(if route == 1 { "image/jpeg" } else { "application/x-tar" })
				.body(bytes.clone().into())
				.send()
				.await
				.unwrap();
		}
		if versioning {
			native
				.client
				.put_bucket_versioning()
				.bucket(&name)
				.versioning_configuration(
					aws_sdk_s3::types::VersioningConfiguration::builder()
						.status(aws_sdk_s3::types::BucketVersioningStatus::Enabled)
						.build(),
				)
				.send()
				.await
				.unwrap();
		}
		let last = owned["buckets"].as_array_mut().unwrap().last_mut().unwrap();
		last["created"] = json!(true);
		std::fs::write(&journal_path, serde_json::to_vec_pretty(&owned).unwrap()).unwrap();
		names.push(name);
	}
	let db = f.state.pool.get().await.unwrap();
	db.execute("INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'time_order',$2) ON CONFLICT(bucket_id) DO UPDATE SET versioning_mode=excluded.versioning_mode",&[&bucket,&if versioning{"on"}else{"off"}]).await.unwrap();
	drop(db);
	let sources = [
		data::source_at(f, bucket, 0, Some(&names[0])).await,
		data::source_at(f, bucket, 1, Some(&names[1])).await,
	];
	let db = f.state.pool.get().await.unwrap();
	for (id, _) in &sources {
		db.execute(
			"UPDATE bucket_source SET applied_state='initializing' WHERE bucket_id=$1 AND source_id=$2",
			&[&bucket, id],
		)
		.await
		.unwrap();
		db.execute(
			"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_attach','running')",
			&[&Uuid::new_v4(), id, &bucket],
		)
		.await
		.unwrap();
	}
	drop(db);
	tokio::time::timeout(std::time::Duration::from_secs(8), async {
		loop {
			let complete: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT inventory_complete FROM virtual_bucket WHERE id=$1", &[&bucket])
				.await
				.unwrap()
				.get(0);
			if complete {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("empty owned versioned buckets must finish actual service inventory");
	sources
}

pub async fn cleanup(sources: &[(Uuid, Native); 2]) {
	assert_owned(sources);
	lifecycle::control("stop").await;
	clean_owned(sources).await;
}

pub async fn cleanup_unversioned(sources: &[(Uuid, Native); 2]) {
	assert_owned(sources);
	lifecycle::control("stop").await;
	for (_, native) in sources {
		assert!(
			native
				.client
				.get_bucket_versioning()
				.bucket(&native.descriptor.bucket)
				.send()
				.await
				.unwrap()
				.status()
				.is_none()
		);
		loop {
			let page = native
				.client
				.list_objects_v2()
				.bucket(&native.descriptor.bucket)
				.max_keys(1000)
				.send()
				.await
				.unwrap();
			if page.contents().is_empty() {
				break;
			}
			let objects = page
				.contents()
				.iter()
				.map(|o| aws_sdk_s3::types::ObjectIdentifier::builder().key(o.key().unwrap()).build().unwrap())
				.collect();
			let result = native
				.client
				.delete_objects()
				.bucket(&native.descriptor.bucket)
				.delete(aws_sdk_s3::types::Delete::builder().set_objects(Some(objects)).build().unwrap())
				.send()
				.await
				.unwrap();
			assert!(result.errors().is_empty());
		}
	}
	clean_owned(sources).await;
}

pub async fn settled(f: &Fixture, bucket: Uuid) {
	settled_within(f, bucket, std::time::Duration::from_secs(12)).await;
}

pub async fn settled_within(f: &Fixture, bucket: Uuid, budget: std::time::Duration) {
	tokio::time::timeout(budget, async {
		loop {
			let quiet: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					r#"SELECT NOT EXISTS(
		 SELECT 1 FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND j.state<>'complete')
		 AND NOT EXISTS(SELECT 1 FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id
		 WHERE o.bucket_id=$1 AND m.request_phase IN ('publish_armed','publish_dispatched','native_completed'))"#,
					&[&bucket],
				)
				.await
				.unwrap()
				.get(0);
			if quiet {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("known jobs and native transports must settle before fixture cleanup");
}

fn assert_owned(sources: &[(Uuid, Native); 2]) {
	let manifest_path = std::path::PathBuf::from(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap());
	let manifest: Value = serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
	let owned: Value = serde_json::from_slice(&std::fs::read(manifest_path.parent().unwrap().join("owned-version-buckets.json")).unwrap()).unwrap();
	assert_eq!(owned["runId"], manifest["runId"]);
	for (_, native) in sources {
		assert!(
			owned["buckets"]
				.as_array()
				.unwrap()
				.iter()
				.any(|entry| entry["created"] == true && entry["endpoint"] == native.descriptor.endpoint && entry["bucket"] == native.descriptor.bucket),
			"cleanup refuses a bucket without its owned creation receipt"
		);
	}
}

pub async fn suspend(f: &Fixture, bucket: Uuid, sources: &[(Uuid, Native); 2]) {
	mode(f, bucket, sources, false).await;
}

pub async fn enable(f: &Fixture, bucket: Uuid, sources: &[(Uuid, Native); 2]) {
	mode(f, bucket, sources, true).await;
}

async fn mode(f: &Fixture, bucket: Uuid, sources: &[(Uuid, Native); 2], enabled: bool) {
	assert_owned(sources);
	for (id, native) in sources {
		native
			.client
			.put_bucket_versioning()
			.bucket(&native.descriptor.bucket)
			.versioning_configuration(
				aws_sdk_s3::types::VersioningConfiguration::builder()
					.status(if enabled {
						aws_sdk_s3::types::BucketVersioningStatus::Enabled
					} else {
						aws_sdk_s3::types::BucketVersioningStatus::Suspended
					})
					.build(),
			)
			.send()
			.await
			.unwrap();
		let journal = s3_hydra::sources::journal::Journal::start(f.state.pool.clone(), *id, 0, 0).await.unwrap();
		let mut probe = s3_hydra::sources::probe::Probe {
			native,
			journal: &journal,
			evidence: Vec::new(),
		};
		probe.safety().await.unwrap();
		if !enabled {
			probe.null_version_delete().await.unwrap();
		}
		probe.cleanup().await.unwrap();
	}
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE bucket_policy SET versioning_mode=$2 WHERE bucket_id=$1",
			&[&bucket, &if enabled { "on" } else { "off" }],
		)
		.await
		.unwrap();
}

async fn clean_owned(sources: &[(Uuid, Native); 2]) {
	for (_, native) in sources {
		for _ in 0..16 {
			let versions = native
				.client
				.list_object_versions()
				.bucket(&native.descriptor.bucket)
				.max_keys(1000)
				.send()
				.await
				.unwrap();
			let uploads = native
				.client
				.list_multipart_uploads()
				.bucket(&native.descriptor.bucket)
				.max_uploads(1000)
				.send()
				.await
				.unwrap();
			if versions.versions().is_empty() && versions.delete_markers().is_empty() && uploads.uploads().is_empty() {
				break;
			}
			for upload in uploads.uploads() {
				native
					.client
					.abort_multipart_upload()
					.bucket(&native.descriptor.bucket)
					.key(upload.key().unwrap())
					.upload_id(upload.upload_id().unwrap())
					.send()
					.await
					.unwrap();
			}
			for (key, version) in versions
				.versions()
				.iter()
				.map(|v| (v.key().unwrap(), v.version_id().unwrap()))
				.chain(versions.delete_markers().iter().map(|v| (v.key().unwrap(), v.version_id().unwrap())))
			{
				if version == "null" {
					let response = native
						.client
						.delete_objects()
						.bucket(&native.descriptor.bucket)
						.delete(
							aws_sdk_s3::types::Delete::builder()
								.objects(aws_sdk_s3::types::ObjectIdentifier::builder().key(key).version_id("null").build().unwrap())
								.build()
								.unwrap(),
						)
						.send()
						.await
						.unwrap();
					assert!(response.errors().is_empty(), "{response:?}");
					continue;
				}
				native
					.client
					.delete_object()
					.bucket(&native.descriptor.bucket)
					.key(key)
					.version_id(version)
					.send()
					.await
					.unwrap();
			}
		}
		let remaining = native
			.client
			.list_object_versions()
			.bucket(&native.descriptor.bucket)
			.max_keys(1)
			.send()
			.await
			.unwrap();
		assert!(
			remaining.versions().is_empty() && remaining.delete_markers().is_empty(),
			"native cleanup remaining: {:?}",
			remaining
		);
		assert!(
			native
				.client
				.list_multipart_uploads()
				.bucket(&native.descriptor.bucket)
				.max_uploads(1)
				.send()
				.await
				.unwrap()
				.uploads()
				.is_empty()
		);
	}
}
