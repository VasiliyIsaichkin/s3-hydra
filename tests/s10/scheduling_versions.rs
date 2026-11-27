use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
	versioned,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};

#[tokio::test]
async fn t10_sched_01_version_deletes_and_logical_copy() {
	for kind in ["unversioned-delete", "marker-delete", "version-delete"] {
		for status in [403, 503] {
			let mut h = Harness::new(if kind == "unversioned-delete" { 2 } else { 0 }).await;
			if kind != "unversioned-delete" {
				h.sources = Box::pin(versioned::sources(&h.f, h.bucket)).await.into_iter().collect();
			}
			let target = h.target(0, "delete").await;
			let v1 = h.clients[0]
				.head_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.send()
				.await
				.unwrap()
				.version_id;
			if kind == "version-delete" {
				h.clients[1]
					.put_object()
					.bucket(h.bucket.to_string())
					.key(&target.key)
					.body(b"surviving-current-version".to_vec().into())
					.send()
					.await
					.unwrap();
				h.wait_copies(&target.key, 2).await;
			}
			let native = &h.sources[1].1;
			let old = native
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
				.into_bytes();
			let baseline: Value =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT jsonb_agg(jsonb_build_array(source_id,operation,feature,state,evidence_level) ORDER BY source_id,operation,feature) FROM capability_evidence",
						&[],
					)
					.await
					.unwrap()
					.get(0);
			let path = format!("/{}/{}", native.descriptor.bucket, target.key);
			let mut fault = json!({"kind":"status","status":status,"method":"DELETE","path":path});
			if status == 503 {
				fault["errorCode"] = json!("SlowDown");
			}
			assert_eq!(control("fault", json!({"route":"B","fault":fault})).await, 200);
			let result = h.clients[1]
				.delete_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.set_version_id(if kind == "version-delete" { v1.clone() } else { None })
				.send()
				.await
				.unwrap();
			if kind == "marker-delete" {
				assert_eq!(result.delete_marker(), Some(true));
			}
			let stats = control_json("stats", json!({"route":"B"})).await;
			assert_eq!(stats["watchedPaths"][&path]["DELETE"], 1);
			let after: Value =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT jsonb_agg(jsonb_build_array(source_id,operation,feature,state,evidence_level) ORDER BY source_id,operation,feature) FROM capability_evidence",
						&[],
					)
					.await
					.unwrap()
					.get(0);
			assert_eq!(baseline, after);
			let raw = native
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
				.into_bytes();
			assert_eq!(raw, old);
			if kind == "version-delete" {
				let current = h.clients[0]
					.get_object()
					.bucket(h.bucket.to_string())
					.key(&target.key)
					.send()
					.await
					.unwrap()
					.body
					.collect()
					.await
					.unwrap()
					.into_bytes();
				assert_eq!(current.as_ref(), b"surviving-current-version");
			} else {
				assert_eq!(
					h.clients[0]
						.get_object()
						.bucket(h.bucket.to_string())
						.key(&target.key)
						.send()
						.await
						.unwrap_err()
						.code(),
					Some("NoSuchKey")
				);
			}
			let operation = h.operation(&target.key).await.unwrap();
			let state:Value=h.f.state.pool.get().await.unwrap().query_one("SELECT jsonb_build_object('state',o.state,'attempts',(SELECT jsonb_agg(jsonb_build_object('phase',m.request_phase,'source',m.source_id)) FROM mutation_attempt m WHERE m.operation_id=o.id)) FROM operation o WHERE o.id=$1",&[&operation]).await.unwrap().get(0);
			assert_eq!(control("fault/clear", json!({"route":"B"})).await, 200);
			println!(
				"p10_evidence: {}",
				json!({"pass":true,"variants":[{"id":format!("T10-SCHED-01:{kind}-{status}"),"pass":true,"clientAck":true,"failedNativeCurrentPreserved":true,"durable":state,"capabilityIntersectionUnchanged":true,"unknownNativePublicationNotReplayed":status==503}]})
			);
			if kind == "unversioned-delete" {
				h.cleanup_target(&target).await;
			} else {
				let sources = h.sources.try_into().ok().unwrap();
				versioned::cleanup(&sources).await;
			}
			h.f.stop().await;
		}
	}
	let h = Harness::new(2).await;
	let src = h.target(0, "put").await;
	let dst = h.target(1, "put").await;
	h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(&src.key)
		.body(b"logical-copy-selected-payload".to_vec().into())
		.send()
		.await
		.unwrap();
	h.wait_copies(&src.key, 2).await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"status","status":429,"retryAfter":"3","method":"PUT","path":format!("/local-b/{}",dst.key)}})
		)
		.await,
		200
	);
	h.clients[1]
		.copy_object()
		.bucket(h.bucket.to_string())
		.key(&dst.key)
		.copy_source(format!("{}/{}", h.bucket, src.key))
		.send()
		.await
		.unwrap();
	assert_eq!(
		h.clients[0]
			.get_object()
			.bucket(h.bucket.to_string())
			.key(&dst.key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
			.as_ref(),
		b"logical-copy-selected-payload"
	);
	assert_eq!(
		h.sources[1]
			.1
			.client
			.get_object()
			.bucket("local-b")
			.key(&dst.key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
			.as_ref(),
		b"previous-crash-object"
	);
	let events = control_json("events", json!({"route":"B"})).await;
	assert!(
		events
			.as_array()
			.unwrap()
			.iter()
			.any(|e| e["event"] == "controlled_xml_error" && e["status"] == 429)
	);
	h.cleanup_target(&src).await;
	h.cleanup_target(&dst).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-SCHED-01:copy","pass":true,"pipeline":"logical bounded read to parallel PutObject","clientAck":true,"failedReplicaRetainsOldBytes":true,"nativeCopyFastPathClaimed":false}]})
	);
	h.f.stop().await;
}
