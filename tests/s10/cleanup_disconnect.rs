use crate::{scenario::Harness, support::lifecycle::fixture_control::control};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use uuid::Uuid;

async fn exact_absence(h: &Harness, key: &str, logical: Uuid) -> Value {
	let ids: Vec<(Uuid, String)> =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query(
				"SELECT source_id,native_upload_id FROM multipart_source WHERE upload_id=$1 AND native_upload_id IS NOT NULL",
				&[&logical],
			)
			.await
			.unwrap()
			.iter()
			.map(|r| (r.get(0), r.get(1)))
			.collect();
	assert_eq!(ids.len(), 2);
	tokio::time::timeout(Duration::from_secs(20), async {
		loop {
			let mut absent = 0;
			for (id, upload) in &ids {
				let native = &h.sources.iter().find(|(s, _)| s == id).unwrap().1;
				if native
					.client
					.list_parts()
					.bucket(&native.descriptor.bucket)
					.key(key)
					.upload_id(upload)
					.send()
					.await
					.is_err_and(|e| e.code() == Some("NoSuchUpload"))
				{
					absent += 1;
				}
			}
			if absent == 2 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(25)).await;
		}
	})
	.await
	.expect("service must abort its exact saved native IDs");
	for (_, native) in &h.sources {
		assert_eq!(
			native
				.client
				.get_object()
				.bucket(&native.descriptor.bucket)
				.key(key)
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
	}
	h.f.state.pool.get().await.unwrap().query_one("SELECT jsonb_build_object('state',state,'cleanup',cleanup_state,'partOutcomes',(SELECT jsonb_agg(n.state) FROM multipart_part_write w JOIN multipart_part_native n ON n.write_id=w.id WHERE w.upload_id=u.logical_upload_id)) FROM multipart_upload u WHERE logical_upload_id=$1",&[&logical]).await.unwrap().get(0)
}

#[tokio::test]
async fn t10_clean_03_client_disconnect_and_orphaned_accepted_parts() {
	for variant in ["disconnect", "orphan-parts"] {
		let mut owners = Vec::new();
		for owner in 0..2 {
			let h = Harness::new(2).await;
			h.multipart_controls().await;
			let target = h.target(owner, "complete").await;
			let upload = target.upload.as_ref().unwrap();
			let logical = Uuid::parse_str(upload).unwrap();
			if variant == "disconnect" {
				let input = json!({"runId":h.manifest["runId"],"owner":owner,"bucket":h.bucket,"key":target.key,"upload":upload,"access":h.keys["sensitive"]["accessKeyId"],"secret":h.keys["sensitive"]["secretAccessKey"]});
				let mut child = tokio::process::Command::new("bun")
					.arg("tools/lab/p10-partial.ts")
					.stdin(Stdio::piped())
					.stdout(Stdio::piped())
					.stderr(Stdio::piped())
					.kill_on_drop(true)
					.spawn()
					.unwrap();
				child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
				let mut output = BufReader::new(child.stdout.take().unwrap());
				let mut line = String::new();
				tokio::time::timeout(Duration::from_secs(10), output.read_line(&mut line))
					.await
					.unwrap()
					.unwrap();
				let ready: Value = serde_json::from_str(&line).unwrap();
				assert_eq!(ready["ready"], true);
				tokio::time::timeout(Duration::from_secs(8), async {
					loop {
						let receiving: bool =
							h.f.state
								.pool
								.get()
								.await
								.unwrap()
								.query_one(
									"SELECT EXISTS(SELECT 1 FROM multipart_part_write WHERE upload_id=$1 AND state='receiving' AND generation>1)",
									&[&logical],
								)
								.await
								.unwrap()
								.get(0);
						if receiving {
							break;
						}
						tokio::time::sleep(Duration::from_millis(20)).await;
					}
				})
				.await
				.unwrap();
				child.kill().await.unwrap();
				assert!(!child.wait().await.unwrap().success());
				h.independent(owner).await;
			} else {
				assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
			}
			h.clients[1 - owner]
				.abort_multipart_upload()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.upload_id(upload)
				.send()
				.await
				.unwrap();
			let state = exact_absence(&h, &target.key, logical).await;
			if variant == "orphan-parts" {
				assert_eq!(state["cleanup"], "clean");
			}
			assert_eq!(h.count(&target.key, "object_revision").await, 1);
			owners.push(
				json!({"owner":owner,"logicalUpload":logical,"nativeIdsAbsent":2,"durableState":state,"clientPartAck":variant=="orphan-parts","oldObjectPreserved":true}),
			);
			h.cleanup_target(&target).await;
			h.f.stop().await;
		}
		println!(
			"p10_evidence: {}",
			json!({"pass":true,"variants":[{"id":format!("T10-CLEAN-03:{variant}"),"pass":true,"owners":owners,"pendingUnknownIsNotCalledClean":true}]})
		);
	}
}
