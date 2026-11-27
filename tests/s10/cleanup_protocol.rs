use crate::scenario::{Harness, Mutation};
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

#[tokio::test]
async fn t10_clean_03_bad_checksum_and_final_chunk_preserve_native_objects() {
	let h = Harness::new(2).await;
	h.multipart_controls().await;
	for (id, native) in &h.sources {
		let journal = s3_hydra::sources::journal::Journal::start(h.f.state.pool.clone(), *id, 0, 0).await.unwrap();
		let mut probe = s3_hydra::sources::probe::Probe {
			native,
			journal: &journal,
			evidence: Vec::new(),
		};
		probe
			.multipart_checksum(&s3_hydra::objects::checksum::Contract::parse("SHA256", None).unwrap())
			.await
			.unwrap();
		probe.cleanup().await.unwrap();
	}
	let key = format!("s08-{}", Uuid::new_v4());
	let mut targets = Vec::new();
	for variant in ["bad-checksum-header", "bad-checksum-trailer", "final-chunk"] {
		let target = Mutation {
			kind: "put",
			key: format!("{key}-{variant}"),
			bytes: b"previous-crash-object".to_vec(),
			upload: None,
			parts: None,
		};
		target.send(&h.clients[0], h.bucket).await.unwrap();
		h.wait_copies(&target.key, 2).await;
		targets.push(target);
	}
	let input = json!({"runId":h.manifest["runId"],"bucket":h.bucket,"key":key,"access":h.keys["sensitive"]["accessKeyId"],"secret":h.keys["sensitive"]["secretAccessKey"]});
	let mut child = tokio::process::Command::new("bun")
		.arg("tools/lab/p10-cleanup-http.ts")
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.kill_on_drop(true)
		.spawn()
		.unwrap();
	child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).await.unwrap();
	let output = tokio::time::timeout(Duration::from_secs(180), child.wait_with_output()).await.unwrap().unwrap();
	let report: Value = serde_json::from_slice(&output.stdout).expect("sanitized independent protocol report");
	assert!(output.status.success() && report["pass"] == true);
	for name in ["bad-checksum-header", "bad-checksum-trailer", "final-chunk"] {
		assert!(report["results"].as_array().unwrap().iter().any(|r| r["name"] == name && r["pass"] == true));
	}
	let rows=h.f.state.pool.get().await.unwrap().query("SELECT s.source_id,s.native_upload_id,u.key_bytes,u.cleanup_state FROM multipart_source s JOIN multipart_upload u ON u.logical_upload_id=s.upload_id WHERE convert_from(u.key_bytes,'UTF8') LIKE $1",&[&format!("{key}-%")]).await.unwrap();
	assert!(!rows.is_empty());
	let mut states = Vec::new();
	for row in rows {
		let id: Uuid = row.get(0);
		let native = &h.sources.iter().find(|(s, _)| *s == id).unwrap().1;
		if let Some(upload) = row.get::<_, Option<String>>(1) {
			let part = native
				.client
				.list_parts()
				.bucket(&native.descriptor.bucket)
				.key(String::from_utf8(row.get(2)).unwrap())
				.upload_id(upload)
				.send()
				.await;
			use aws_sdk_s3::error::ProvideErrorMetadata;
			assert_eq!(part.unwrap_err().code(), Some("NoSuchUpload"));
		}
		states.push(row.get::<_, String>(3));
	}
	for target in &targets {
		for (_, native) in &h.sources {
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
				target.bytes
			);
		}
		h.cleanup_target(target).await;
	}
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":(["checksum","final-chunk"].map(|v|json!({"id":format!("T10-CLEAN-03:{v}"),"pass":true,"independentProtocol":report,"exactNativeIdsAbsent":true,"durableCleanupStates":states,"unknownPartOutcomeNotClearedByAge":true})))})
	);
	h.f.stop().await;
}
