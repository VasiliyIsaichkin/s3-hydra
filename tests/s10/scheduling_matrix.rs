use crate::{
	scenario::{Harness, Mutation},
	support::lifecycle::fixture_control::{control, control_json},
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use std::time::Duration;

const APIS: [&str; 8] = ["put", "create", "part", "complete", "abort", "delete", "head", "get"];

async fn capabilities(h: &Harness) -> Value {
	h.f.state.pool.get().await.unwrap().query_one("SELECT COALESCE(jsonb_agg(jsonb_build_array(source_id,config_generation,credential_generation,operation,feature,state,evidence_level) ORDER BY source_id,operation,feature,evidence_level),'[]') FROM capability_evidence",&[]).await.unwrap().get(0)
}

async fn dispatch(h: &Harness, target: &Mutation, api: &str, owner: usize) -> Result<Value, String> {
	let sdk = &h.clients[owner];
	let bucket = h.bucket.to_string();
	let key = &target.key;
	match api {
		"put" | "complete" | "delete" => target.send(sdk, h.bucket).await,
		"create" => sdk
			.create_multipart_upload()
			.bucket(bucket)
			.key(key)
			.send()
			.await
			.map(|r| json!({"upload":r.upload_id}))
			.map_err(|e| e.code().unwrap_or("Transport").to_owned()),
		"part" => sdk
			.upload_part()
			.bucket(bucket)
			.key(key)
			.upload_id(target.upload.as_ref().unwrap())
			.part_number(2)
			.body(vec![67; 1048576].into())
			.send()
			.await
			.map(|r| json!({"etag":r.e_tag}))
			.map_err(|e| e.code().unwrap_or("Transport").to_owned()),
		"abort" => sdk
			.abort_multipart_upload()
			.bucket(bucket)
			.key(key)
			.upload_id(target.upload.as_ref().unwrap())
			.send()
			.await
			.map(|_| json!({}))
			.map_err(|e| e.code().unwrap_or("Transport").to_owned()),
		"head" => sdk
			.head_object()
			.bucket(bucket)
			.key(key)
			.send()
			.await
			.map(|r| json!({"bytes":r.content_length}))
			.map_err(|e| e.code().unwrap_or("Transport").to_owned()),
		"get" => {
			let r = sdk
				.get_object()
				.bucket(bucket)
				.key(key)
				.send()
				.await
				.map_err(|e| e.code().unwrap_or("Transport").to_owned())?;
			let bytes = r.body.collect().await.map_err(|_| "BodyFailure".to_owned())?.into_bytes();
			assert_eq!(bytes.as_ref(), b"previous-crash-object");
			Ok(json!({"bytes":bytes.len()}))
		}
		_ => unreachable!(),
	}
}

async fn case(api: &str, fault: &str, bad: usize, ordinal: usize) -> Value {
	let h = Harness::new(2).await;
	if matches!(api, "create" | "part" | "complete" | "abort") {
		h.multipart_controls().await;
	}
	let target = h
		.target(
			ordinal % 2,
			if matches!(api, "part" | "complete" | "abort") {
				"complete"
			} else if api == "delete" {
				"delete"
			} else {
				"put"
			},
		)
		.await;
	if matches!(api, "head" | "get") {
		let mut db = h.f.state.pool.get().await.unwrap();
		let tx = db.transaction().await.unwrap();
		tx.execute("UPDATE bucket_source SET read_priority=NULL WHERE bucket_id=$1", &[&h.bucket])
			.await
			.unwrap();
		tx.execute(
			"UPDATE bucket_source SET read_priority=0 WHERE bucket_id=$1 AND source_id=$2",
			&[&h.bucket, &h.sources[bad].0],
		)
		.await
		.unwrap();
		tx.commit().await.unwrap();
		assert!(dispatch(&h, &target, api, ordinal % 2).await.is_ok());
	}
	let baseline = capabilities(&h).await;
	let route = if bad == 0 { "A" } else { "B" };
	let path = format!("/local-{}/{}", if bad == 0 { "a" } else { "b" }, target.key);
	let method = match api {
		"put" | "part" => "PUT",
		"create" | "complete" => "POST",
		"abort" | "delete" => "DELETE",
		"head" => "HEAD",
		_ => "GET",
	};
	let mut injected = if fault == "transport" {
		json!({"kind":"reset"})
	} else {
		json!({"kind":"status","status":fault.parse::<u16>().unwrap(),"retryAfter":"3"})
	};
	if fault == "503" {
		injected["errorCode"] = json!("SlowDown");
	}
	injected["method"] = json!(method);
	injected["path"] = json!(path);
	if let Some(query) = match api {
		"create" => Some("uploads"),
		"part" => Some("partNumber"),
		"complete" | "abort" => Some("uploadId"),
		_ => None,
	} {
		injected["queryKey"] = json!(query);
	}
	assert_eq!(control("fault", json!({"route":route,"fault":injected})).await, 200);
	let outcome = dispatch(&h, &target, api, ordinal % 2).await;
	assert!(outcome.is_ok(), "one healthy copy/anchor must keep {api} usable: {outcome:?}");
	let stats = tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			let stats = control_json("stats", json!({"route":route})).await;
			if stats["watchedPaths"][&path][method].as_u64().unwrap_or(0) > 0 {
				break stats;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("a first-copy ACK must not cancel the other branch's authorized dispatch");
	assert!(
		stats["watchedPaths"][&path][method].as_u64().unwrap_or(0) > 0,
		"the exact native fault must be reached"
	);
	if fault != "transport" {
		let events = control_json("events", json!({"route":route})).await;
		assert!(
			events
				.as_array()
				.unwrap()
				.iter()
				.any(|e| e["event"] == "controlled_xml_error" && e["status"] == fault.parse::<u16>().unwrap())
		);
	}
	assert_eq!(baseline, capabilities(&h).await, "health cannot expand the feature intersection");
	assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
	let native = &h.sources[bad].1;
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
	assert_eq!(raw.as_ref(), b"previous-crash-object", "failed native mutation must preserve the old payload");
	let good = &h.sources[1 - bad].1;
	let accepted = good.client.get_object().bucket(&good.descriptor.bucket).key(&target.key).send().await;
	if api == "delete" {
		assert_eq!(accepted.unwrap_err().code(), Some("NoSuchKey"));
	} else {
		assert_eq!(
			accepted.unwrap().body.collect().await.unwrap().into_bytes().as_ref(),
			if matches!(api, "put" | "complete") {
				target.bytes.as_slice()
			} else {
				b"previous-crash-object".as_slice()
			}
		);
	}
	let before_cleanup:Value=h.f.state.pool.get().await.unwrap().query_one("SELECT jsonb_build_object('attempts',COALESCE((SELECT jsonb_agg(jsonb_build_object('phase',m.request_phase,'verification',m.verification_state,'nativeResult',m.native_result-'facts') ORDER BY m.id) FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.source_id=$3),'[]'),'multipart',COALESCE((SELECT jsonb_agg(jsonb_build_object('state',s.state,'hasNativeId',s.native_upload_id IS NOT NULL,'error',s.last_error) ORDER BY s.upload_id) FROM multipart_source s JOIN multipart_upload u ON u.logical_upload_id=s.upload_id WHERE u.bucket_id=$1 AND u.key_bytes=$2 AND s.source_id=$3),'[]'))",&[&h.bucket,&target.key.as_bytes(),&h.sources[bad].0]).await.unwrap().get(0);
	if matches!(api, "put" | "delete" | "complete") && fault != "403" {
		assert!(
			before_cleanup["attempts"]
				.as_array()
				.unwrap()
				.iter()
				.any(|a| a["phase"] == "publish_dispatched"),
			"sent mutation without a receipt stays quarantined"
		);
	}
	if matches!(api, "create" | "part" | "abort") {
		let upload = if api == "create" {
			outcome.as_ref().unwrap()["upload"].as_str().unwrap()
		} else {
			target.upload.as_deref().unwrap()
		};
		let _ = h.clients[1 - ordinal % 2]
			.abort_multipart_upload()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.upload_id(upload)
			.send()
			.await;
	}
	// Exact random test Key; no foreign same-Key uploads are introduced in this matrix.
	h.cleanup_target(&target).await;
	let evidence = json!({"id":format!("T10-SCHED-01:{api}-{}-{fault}",route.to_lowercase()),"pass":true,"owner":ordinal%2,"clientAck":true,"featureIntersectionUnchanged":true,"nativeCalls":stats["watchedPaths"][&path],"durableBeforeHarnessCleanup":before_cleanup,"limitation":if matches!(api,"put"|"delete"|"complete")&&fault!="403"{"unknown native publication is retained, not blindly retried"}else{"owned cleanup is separate from service convergence"}});
	h.f.stop().await;
	evidence
}

#[tokio::test]
async fn t10_sched_01_native_api_fault_matrix() {
	let mut ordinal = 0;
	for api in APIS {
		for fault in ["429", "503", "403", "transport"] {
			let result = Box::pin(case(api, fault, 1, ordinal)).await;
			println!("p10_evidence: {}", json!({"pass":true,"variants":[result]}));
			ordinal += 1;
		}
	}
	for api in ["put", "part", "complete", "delete"] {
		for fault in ["429", "503"] {
			let result = Box::pin(case(api, fault, 0, ordinal)).await;
			println!("p10_evidence: {}", json!({"pass":true,"variants":[result]}));
			ordinal += 1;
		}
	}
}
