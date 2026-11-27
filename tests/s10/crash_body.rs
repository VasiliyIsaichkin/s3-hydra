use crate::{scenario::Harness, support::lifecycle::fixture_control::control};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

#[tokio::test]
async fn t10_crash_03_unverified_body_and_part() {
	let h = Harness::new(1).await;
	h.multipart_controls().await;
	for owner in 0..2 {
		for kind in ["put9m", "part8m"] {
			let target = h.target(owner, if kind == "part8m" { "complete" } else { "put" }).await;
			let upload = if kind == "part8m" { target.upload.clone() } else { None };
			let input = json!({"runId":h.manifest["runId"],"owner":owner,"bucket":h.bucket,"key":target.key,"upload":upload,"access":h.keys["sensitive"]["accessKeyId"],"secret":h.keys["sensitive"]["secretAccessKey"]});
			let mut child = tokio::process::Command::new("bun")
				.arg("tools/lab/p10-partial.ts")
				.current_dir(env!("CARGO_MANIFEST_DIR"))
				.stdin(std::process::Stdio::piped())
				.stdout(std::process::Stdio::piped())
				.stderr(std::process::Stdio::piped())
				.kill_on_drop(true)
				.spawn()
				.unwrap();
			child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
			let mut out = BufReader::new(child.stdout.take().unwrap());
			let mut first = String::new();
			tokio::time::timeout(Duration::from_secs(10), out.read_line(&mut first)).await.unwrap().unwrap();
			let ready: Value = serde_json::from_str(&first).expect("partial client must report the deliberately incomplete prefix");
			assert_eq!(ready["ready"], true);
			assert!(ready["sentBytes"].as_u64().unwrap() < ready["expectedBytes"].as_u64().unwrap());
			tokio::time::timeout(Duration::from_secs(8),async{loop{
			let active:bool=if let Some(upload)=&upload {
				let id=uuid::Uuid::parse_str(upload).unwrap();
				h.f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM multipart_part_write WHERE upload_id=$1 AND state='receiving' AND generation>1)",&[&id]).await.unwrap().get(0)
			}else{
					h.f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM operation o JOIN mutation_attempt m ON m.operation_id=o.id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND o.state='prepared' AND m.native_upload_id IS NOT NULL)",&[&h.bucket,&target.key.as_bytes()]).await.unwrap().get(0)
			};
			if active{break;}tokio::time::sleep(Duration::from_millis(20)).await;
		}}).await.expect("server accepted only an incomplete body, with durable receiving state");
			h.independent(owner).await;
			assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
			let exit = tokio::time::timeout(Duration::from_secs(5), child.wait()).await.unwrap().unwrap();
			let mut rest = String::new();
			out.read_to_string(&mut rest).await.unwrap();
			assert!(exit.success(), "partial client must observe an actual disconnect without a success response");
			assert_eq!(serde_json::from_str::<Value>(rest.trim()).unwrap()["clientAck"], false);
			assert_eq!(control("restart", json!({"index":owner})).await, 200);
			let old = h.sources[0]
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
				.unwrap()
				.into_bytes();
			assert_eq!(old.as_ref(), b"previous-crash-object");
			assert_eq!(h.count(&target.key, "object_revision").await, 1);
			if let Some(upload) = &upload {
				h.clients[1 - owner]
					.abort_multipart_upload()
					.bucket(h.bucket.to_string())
					.key(&target.key)
					.upload_id(upload)
					.send()
					.await
					.unwrap();
			} else {
				h.f.state.pool.get().await.unwrap().execute("UPDATE mutation_attempt m SET worker_lease_until=clock_timestamp()-interval '1 second' FROM operation o WHERE o.id=m.operation_id AND o.bucket_id=$1 AND o.key_bytes=$2 AND m.completion_authorized=false",&[&h.bucket,&target.key.as_bytes()]).await.unwrap();
				h.f.state.pool.get().await.unwrap().execute("UPDATE object_body_lease b SET expires_at=clock_timestamp()-interval '1 second' FROM operation o WHERE o.id=b.operation_id AND o.bucket_id=$1 AND o.key_bytes=$2",&[&h.bucket,&target.key.as_bytes()]).await.unwrap();
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.execute(
						"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE bucket_id=$1 AND key_bytes=$2",
						&[&h.bucket, &target.key.as_bytes()],
					)
					.await
					.unwrap();
			}
			tokio::time::timeout(Duration::from_secs(15), async {
				loop {
					let list = h.sources[0]
						.1
						.client
						.list_multipart_uploads()
						.bucket("local-a")
						.prefix(&target.key)
						.send()
						.await
						.unwrap();
					if !list.uploads().iter().any(|u| u.key() == Some(target.key.as_str())) {
						break;
					}
					tokio::time::sleep(Duration::from_millis(50)).await;
				}
			})
			.await
			.expect("service cleanup of the exact known MPU must complete");
			h.cleanup_target(&target).await;
			println!(
				"p10_evidence: {}",
				json!({"pass":true,"variants":[{"id":format!("T10-CRASH-03:owner{owner}-{kind}"),"pass":true,"client":ready,"clientAck":false,"nativeMpuRemaining":0,"leaseClock":"owned fixture expiry after owner death"}]})
			);
		}
	}
	for owner in 0..2 {
		let port = h.manifest["ports"]["hydra"][owner]["operations"].as_u64().unwrap() as u16;
		assert_eq!(crate::budgets::metric(port, "s3_hydra_body_credit_in_use_bytes").await, 0);
	}
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-RES-02:hard-kill","pass":true,"owners":2,"bodyCreditsAfterRestart":0,"nativeMpuRemaining":0}]})
	);
	h.f.stop().await;
}
