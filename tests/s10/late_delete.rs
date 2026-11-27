use crate::{
	late_owner::{blocked, effect, owner_id, stale_authority},
	scenario::Harness,
	support::lifecycle::fixture_control::{control, tcp},
	versioned,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t10_late_02_delete_and_exact_version_keep_distinct_guarantees() {
	for variant in ["delete", "new-head"] {
		let mut owners = Vec::new();
		for owner in 0..2 {
			let h = Harness::new(1).await;
			let target = h.target(owner, "delete").await;
			let old = owner_id(&h, owner);
			let barrier = Uuid::new_v4().to_string();
			assert_eq!(
				control(
					"fault",
					json!({"route":"A","fault":{"kind":"buffered-late","method":"DELETE","path":format!("/local-a/{}",target.key),"barrier":barrier}})
				)
				.await,
				200
			);
			let sdk = h.clients[owner].clone();
			let request = target.clone();
			let bucket = h.bucket;
			let pending = tokio::spawn(async move { request.send(&sdk, bucket).await });
			assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
			let operation = h.operation(&target.key).await.unwrap();
			assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
			assert!(pending.await.unwrap().is_err());
			let authority = stale_authority(&h, operation, old).await;
			blocked(&h, &target, 1 - owner).await;
			h.independent(owner).await;
			if variant == "new-head" {
				let native = &h.sources[0].1;
				native
					.client
					.put_object()
					.bucket("local-a")
					.key(&target.key)
					.body(b"externally-new-current-head".to_vec().into())
					.send()
					.await
					.unwrap();
				assert_eq!(
					native
						.client
						.get_object()
						.bucket("local-a")
						.key(&target.key)
						.send()
						.await
						.unwrap()
						.body
						.collect()
						.await
						.unwrap()
						.into_bytes()
						.as_ref(),
					b"externally-new-current-head"
				);
			}
			assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
			assert_eq!(effect("A", &barrier).await, 204);
			assert_eq!(
				h.sources[0]
					.1
					.client
					.get_object()
					.bucket("local-a")
					.key(&target.key)
					.send()
					.await
					.unwrap_err()
					.code(),
				Some("NoSuchKey")
			);
			assert_eq!(h.count(&target.key, "object_revision").await, 1);
			blocked(&h, &target, 1 - owner).await;
			owners.push(json!({"owner":owner,"operation":operation,"authority":authority,"lateNativeStatus":204,"logicalDeleteAck":false,"oldPgRevisionUnchanged":true,"physicalFencingClaimed":false}));
			h.cleanup_target(&target).await;
			h.f.stop().await;
		}
		println!(
			"p10_evidence: {}",
			json!({"pass":true,"variants":[{"id":format!("T10-LATE-02:{variant}"),"pass":true,"owners":owners,"limitation":"unconditional late DELETE can remove an external successor; PG quarantine is not native fencing"}]})
		);
	}
	let mut owners = Vec::new();
	for owner in 0..2 {
		let mut h = Harness::new(0).await;
		h.sources = Box::pin(versioned::sources(&h.f, h.bucket)).await.into_iter().collect();
		let target = h.target(owner, "delete").await;
		let v1 = h.clients[owner]
			.head_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.send()
			.await
			.unwrap()
			.version_id
			.unwrap();
		let v2 = h.clients[1 - owner]
			.put_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.body(b"latest-known-version".to_vec().into())
			.send()
			.await
			.unwrap()
			.version_id
			.unwrap();
		h.wait_copies(&target.key, 2).await;
		let native_v1:String=h.f.state.pool.get().await.unwrap().query_one("SELECT r.native_version_id FROM replica_state r JOIN object_version v ON v.revision_id=r.revision_id WHERE v.bucket_id=$1 AND v.key_bytes=$2 AND v.wire_version_id=$3 AND r.source_id=$4",&[&h.bucket,&target.key.as_bytes(),&v1,&h.sources[0].0]).await.unwrap().get(0);
		let old = owner_id(&h, owner);
		let barrier = Uuid::new_v4().to_string();
		let path = format!("/{}/{}", h.sources[0].1.descriptor.bucket, target.key);
		tcp("edge-B", false).await;
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"buffered-late","method":"DELETE","path":path,"queryKey":"versionId","queryValue":native_v1,"barrier":barrier}})
			)
			.await,
			200
		);
		let request = h.clients[owner].delete_object().bucket(h.bucket.to_string()).key(&target.key).version_id(&v1);
		let pending = tokio::spawn(async move { request.send().await.is_ok() });
		assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
		let operation = h.operation(&target.key).await.unwrap();
		tokio::time::timeout(Duration::from_secs(5), async {
			loop {
				let rejected: bool =
					h.f.state
						.pool
						.get()
						.await
						.unwrap()
						.query_one(
							"SELECT EXISTS(SELECT 1 FROM mutation_attempt WHERE operation_id=$1 AND source_id=$2 AND request_phase='rejected')",
							&[&operation, &h.sources[1].0],
						)
						.await
						.unwrap()
						.get(0);
				if rejected {
					break;
				}
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.unwrap();
		assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
		assert!(!pending.await.unwrap());
		let authority = stale_authority(&h, operation, old).await;
		assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
		assert_eq!(effect("A", &barrier).await, 204);
		let native = &h.sources[0].1;
		assert_eq!(
			native
				.client
				.get_object()
				.bucket(&native.descriptor.bucket)
				.key(&target.key)
				.version_id(&native_v1)
				.send()
				.await
				.unwrap_err()
				.code(),
			Some("NoSuchVersion")
		);
		assert_eq!(
			native
				.client
				.get_object()
				.bucket(&native.descriptor.bucket)
				.key(&target.key)
				.send()
				.await
				.unwrap()
				.body
				.collect()
				.await
				.unwrap()
				.into_bytes()
				.as_ref(),
			b"latest-known-version"
		);
		let read = h.clients[1 - owner]
			.get_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.version_id(&v2)
			.send()
			.await
			.unwrap();
		assert_eq!(read.body.collect().await.unwrap().into_bytes().as_ref(), b"latest-known-version");
		assert_eq!(h.count(&target.key, "object_revision").await, 2);
		owners.push(json!({"owner":owner,"operation":operation,"authority":authority,"targetVersion":v1,"currentVersion":v2,"exactNativeTargetAbsent":true,"latestVersionReadable":true,"clientAck":false}));
		tcp("edge-B", true).await;
		let sources = h.sources.try_into().ok().unwrap();
		versioned::cleanup(&sources).await;
		h.f.stop().await;
	}
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-LATE-02:delete-version","pass":true,"owners":owners,"outcome":"exact immutable target does not delete the newer version; missing receipt remains journaled"}]})
	);
}
