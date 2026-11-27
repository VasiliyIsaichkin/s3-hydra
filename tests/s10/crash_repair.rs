use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, tcp},
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

async fn quiet_secondary(h: &Harness, key: &str) {
	tokio::time::timeout(Duration::from_secs(5),async{loop{
		let done:bool=h.f.state.pool.get().await.unwrap().query_one("SELECT NOT EXISTS(SELECT 1 FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3 AND m.request_phase IN ('publish_armed','publish_dispatched','native_completed','create_dispatched','staging'))",&[&h.bucket,&key.as_bytes(),&h.sources[1].0]).await.unwrap().get(0);
		if done{break;}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.expect("refused secondary request must have its durable terminal receipt before the post-ACK kill");
}

#[tokio::test]
async fn t10_crash_08_acked_replication_survives_owner_loss() {
	let h = Harness::new(2).await;
	h.multipart_controls().await;
	for owner in 0..2 {
		for kind in ["put9m", "delete"] {
			let mut target = h.target(owner, if kind == "delete" { "delete" } else { "put" }).await;
			if kind == "put9m" {
				target.bytes = (0..9 * 1048576).map(|n| ((n * 31) ^ (n >> 7) ^ 1010) as u8).collect();
			}
			tcp("edge-B", false).await;
			let ack = target.send(&h.clients[owner], h.bucket).await.unwrap();
			let mut lock = h.f.owner.get().await.unwrap();
			let tx = lock.transaction().await.unwrap();
			tx.query_one("SELECT j.id FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND r.key_bytes=$2 AND j.destination_source_id=$3 ORDER BY r.logical_order DESC LIMIT 1 FOR UPDATE OF j",&[&h.bucket,&target.key.as_bytes(),&h.sources[1].0]).await.unwrap();
			quiet_secondary(&h, &target.key).await;
			assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
			tx.rollback().await.unwrap();
			drop(lock);
			assert_eq!(control("restart", json!({"index":owner})).await, 200);
			tcp("edge-B", true).await;
			h.wait_copies(&target.key, 2).await;
			for (_, native) in &h.sources {
				let value = native.client.get_object().bucket(&native.descriptor.bucket).key(&target.key).send().await;
				if kind == "delete" {
					assert_eq!(value.unwrap_err().code(), Some("NoSuchKey"));
				} else {
					assert_eq!(value.unwrap().body.collect().await.unwrap().into_bytes().as_ref(), target.bytes);
				}
				let uploads = native
					.client
					.list_multipart_uploads()
					.bucket(&native.descriptor.bucket)
					.prefix(&target.key)
					.send()
					.await
					.unwrap();
				assert!(!uploads.uploads().iter().any(|u| u.key() == Some(target.key.as_str())));
			}
			assert_eq!(h.count(&target.key, "object_revision").await, 2);
			h.cleanup_target(&target).await;
			println!(
				"p10_evidence: {}",
				json!({"pass":true,"variants":[{"id":format!("T10-CRASH-08:owner{owner}-{kind}"),"pass":true,"ack":ack,"replicas":2,"revisions":2,"manualReenqueue":false}]})
			);
		}
	}
	h.f.stop().await;
}

async fn reconcile_off(h: &Harness, source: Uuid) {
	let admin = h.f.login().await;
	let path = format!("/buckets/{}/sources/{source}", h.bucket);
	let current = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
	let off =
		h.f.call(
			"PATCH",
			&path,
			json!({"observeExternal":false}),
			&admin,
			current.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(off.status, 200);
	let current = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
	let operation =
		h.f.call("POST", &format!("{path}/reconcile"), json!({}), &admin, current.body["revision"].as_str(), None)
			.await;
	assert_eq!(operation.status, 202);
	let id = Uuid::parse_str(operation.body["id"].as_str().unwrap()).unwrap();
	tokio::time::timeout(Duration::from_secs(30), async {
		loop {
			let state: String =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one("SELECT state FROM source_operation WHERE id=$1", &[&id])
					.await
					.unwrap()
					.get(0);
			if state != "running" {
				assert_eq!(state, "succeeded");
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
}

#[tokio::test]
async fn t10_crash_09_loss_never_serves_stale_bytes() {
	let h = Harness::new(2).await;
	for owner in 0..2 {
		let target = h.target(owner, "put").await;
		tcp("edge-B", false).await;
		target.send(&h.clients[owner], h.bucket).await.unwrap();
		let mut lock = h.f.owner.get().await.unwrap();
		let tx = lock.transaction().await.unwrap();
		tx.query_one("SELECT j.id FROM repair_job j JOIN object_revision r ON r.id=j.revision_id WHERE r.bucket_id=$1 AND r.key_bytes=$2 AND j.destination_source_id=$3 ORDER BY r.logical_order DESC LIMIT 1 FOR UPDATE OF j",&[&h.bucket,&target.key.as_bytes(),&h.sources[1].0]).await.unwrap();
		quiet_secondary(&h, &target.key).await;
		h.sources[0].1.client.delete_object().bucket("local-a").key(&target.key).send().await.unwrap();
		assert_eq!(control("restart", json!({"index":owner,"hard":true})).await, 200);
		tcp("edge-B", true).await;
		tx.rollback().await.unwrap();
		drop(lock);
		let stale = h.sources[1]
			.1
			.client
			.get_object()
			.bucket("local-b")
			.key(&target.key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes();
		assert_eq!(stale.as_ref(), b"previous-crash-object", "B really contains an older revision");
		let unavailable = h.clients[1 - owner]
			.get_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.send()
			.await
			.unwrap_err();
		assert_eq!(unavailable.code(), Some("ServiceUnavailable"));
		for (source, _) in &h.sources {
			reconcile_off(&h, *source).await;
		}
		let state: String =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT state FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
					&[&h.bucket, &target.key.as_bytes()],
				)
				.await
				.unwrap()
				.get(0);
		assert_eq!(state, "payload_lost");
		assert_eq!(h.count(&target.key, "object_revision").await, 2);
		h.cleanup_target(&target).await;
		println!(
			"p10_evidence: {}",
			json!({"pass":true,"variants":[{"id":format!("T10-CRASH-09:owner{owner}-put-sole-copy"),"pass":true,"state":state,"status":503,"staleReplicaServed":false}]})
		);
	}
	h.f.stop().await;
}
