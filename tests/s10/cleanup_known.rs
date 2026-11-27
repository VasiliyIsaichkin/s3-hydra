use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use uuid::Uuid;

async fn phase(h: &Harness, upload: Uuid, source: Uuid) -> String {
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT state FROM multipart_source WHERE upload_id=$1 AND source_id=$2", &[&upload, &source])
		.await
		.unwrap()
		.get(0)
}

async fn clean(h: &Harness, upload: Uuid) {
	tokio::time::timeout(Duration::from_secs(30), async {
		loop {
			let done: bool =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT state='aborted' AND cleanup_state='clean' FROM multipart_upload WHERE logical_upload_id=$1",
						&[&upload],
					)
					.await
					.unwrap()
					.get(0);
			if done {
				break;
			}
			tokio::time::sleep(Duration::from_millis(25)).await;
		}
	})
	.await
	.expect("known native IDs must be cleaned by the service");
}

#[tokio::test]
async fn t10_clean_01_known_upload_retry_permissions_and_restart() {
	for (index, variant) in ["429", "503", "403", "lost-response", "restart"].into_iter().enumerate() {
		let h = Harness::new(2).await;
		h.multipart_controls().await;
		let target = h.target(index % 2, "put").await;
		let upload = h.clients[index % 2]
			.create_multipart_upload()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.send()
			.await
			.unwrap()
			.upload_id
			.unwrap();
		let logical = Uuid::parse_str(&upload).unwrap();
		let ids: Vec<(Uuid, String)> =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query(
					"SELECT source_id,native_upload_id FROM multipart_source WHERE upload_id=$1 ORDER BY source_id",
					&[&logical],
				)
				.await
				.unwrap()
				.iter()
				.map(|r| (r.get(0), r.get(1)))
				.collect();
		assert_eq!(ids.len(), 2);
		let path = format!("/local-a/{}", target.key);
		let fault = match variant {
			"lost-response" => json!({"kind":"lost-response-after-commit","method":"DELETE","path":path,"queryKey":"uploadId"}),
			_ => {
				json!({"kind":"status","status":if variant=="403"{403}else if variant=="429"{429}else{503},"retryAfter":"3","method":"DELETE","path":path,"queryKey":"uploadId"})
			}
		};
		assert_eq!(control("fault", json!({"route":"A","fault":fault})).await, 200);
		let started = Instant::now();
		h.clients[index % 2]
			.abort_multipart_upload()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.upload_id(&upload)
			.send()
			.await
			.unwrap();
		let initial = tokio::time::timeout(Duration::from_secs(12), async {
			loop {
				let state = phase(&h, logical, h.sources[0].0).await;
				if state != "cleanup_leased" {
					break state;
				}
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		})
		.await
		.expect("a concurrent background claim must settle before reading its outcome");
		assert_eq!(initial, if variant == "403" { "cleanup_blocked" } else { "abort_pending" });
		if matches!(variant, "429" | "503") {
			let state =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_opt(
						"SELECT last_status,retry_at>clock_timestamp(),strikes FROM source_backpressure WHERE source_id=$1",
						&[&h.sources[0].0],
					)
					.await
					.unwrap();
			assert!(state.is_some(), "cleanup must participate in shared source backpressure");
			let state = state.unwrap();
			assert_eq!(state.get::<_, i32>(0), variant.parse::<i32>().unwrap());
			assert!(state.get::<_, bool>(1));
			assert_eq!(state.get::<_, i32>(2), 1);
		}
		if variant == "403" {
			// Neither a retry timer nor a successful unrelated GET is permission evidence.
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.execute(
					"UPDATE multipart_source SET next_attempt_at=clock_timestamp()-interval '1 day' WHERE upload_id=$1",
					&[&logical],
				)
				.await
				.unwrap();
			h.sources[0]
				.1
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
				.unwrap();
			h.clients[1 - index % 2]
				.abort_multipart_upload()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.upload_id(&upload)
				.send()
				.await
				.unwrap();
			assert_eq!(phase(&h, logical, h.sources[0].0).await, "cleanup_blocked");
			h.multipart_controls().await;
		}
		if variant == "restart" {
			for owner in 0..2 {
				assert_eq!(control("restart", json!({"index":owner,"hard":true})).await, 200);
			}
		}
		clean(&h, logical).await;
		for (id, upload_id) in &ids {
			let native = &h.sources.iter().find(|(s, _)| s == id).unwrap().1;
			let absent = native
				.client
				.list_parts()
				.bucket(&native.descriptor.bucket)
				.key(&target.key)
				.upload_id(upload_id)
				.send()
				.await
				.unwrap_err();
			assert_eq!(absent.code(), Some("NoSuchUpload"));
			let bytes = native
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
			assert_eq!(bytes.as_ref(), b"previous-crash-object");
		}
		let stats: Value = control_json("stats", json!({"route":"A"})).await;
		assert!(stats["watchedPaths"][&path]["DELETE"].as_u64().unwrap() >= 2);
		assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
		if matches!(variant, "429" | "503") {
			assert!(started.elapsed() >= Duration::from_secs(3));
		}
		h.cleanup_target(&target).await;
		let case_variant = match variant {
			"429" => "abort429",
			"503" => "abort503",
			"403" => "abort403",
			"lost-response" => "abort-lost-reply",
			_ => "restart",
		};
		println!(
			"p10_evidence: {}",
			json!({"pass":true,"variants":[{"id":format!("T10-CLEAN-01:{case_variant}"),"pass":true,"logicalUpload":logical,"knownIds":2,"initialState":initial,"cleanup":"service-confirmed NoSuchUpload on both exact IDs","oldObjectPreserved":true,"elapsedMs":started.elapsed().as_millis()}]})
		);
		h.f.stop().await;
	}
}
