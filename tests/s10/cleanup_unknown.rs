use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t10_clean_02_unknown_create_never_guesses_foreign_same_key_id() {
	let h = Harness::new(2).await;
	h.multipart_controls().await;
	let target = h.target(0, "put").await;
	let path = format!("/local-b/{}", target.key);
	let foreign = h.sources[1]
		.1
		.client
		.create_multipart_upload()
		.bucket("local-b")
		.key(&target.key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let before = control_json("create-receipts", json!({"route":"B"})).await;
	let horizon = before["entries"]
		.as_array()
		.unwrap()
		.iter()
		.map(|e| e["sequence"].as_u64().unwrap())
		.max()
		.unwrap_or(0);
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"lost-response-after-commit","method":"POST","path":path,"queryKey":"uploads"}})
		)
		.await,
		200
	);
	let upload = h.clients[0]
		.create_multipart_upload()
		.bucket(h.bucket.to_string())
		.key(&target.key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let logical = Uuid::parse_str(&upload).unwrap();
	let receipt = tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			let journal = control_json("create-receipts", json!({"route":"B"})).await;
			let entry = journal["entries"]
				.as_array()
				.unwrap()
				.iter()
				.find(|e| e["sequence"].as_u64().unwrap() > horizon && e["path"] == path && e["uploadId"] != foreign)
				.cloned();
			if let Some(entry) = entry
				&& journal["journaledThrough"].as_u64().unwrap() >= entry["sequence"].as_u64().unwrap()
			{
				break entry;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("fixture must independently persist its exact own ID before losing the reply");
	let own = receipt["uploadId"].as_str().unwrap().to_owned();
	assert_ne!(foreign, own);
	let unknown =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT native_upload_id,state FROM multipart_source WHERE upload_id=$1 AND source_id=$2",
				&[&logical, &h.sources[1].0],
			)
			.await
			.unwrap();
	assert!(unknown.get::<_, Option<String>>(0).is_none());
	assert_eq!(unknown.get::<_, String>(1), "indeterminate");
	let stats = control_json("stats", json!({"route":"B"})).await;
	h.clients[1]
		.abort_multipart_upload()
		.bucket(h.bucket.to_string())
		.key(&target.key)
		.upload_id(&upload)
		.send()
		.await
		.unwrap();
	for owner in 0..2 {
		assert_eq!(control("restart", json!({"index":owner,"hard":true})).await, 200);
	}
	let preserved:Value=h.f.state.pool.get().await.unwrap().query_one("SELECT jsonb_build_object('phase',s.state,'hasNativeId',s.native_upload_id IS NOT NULL,'cleanupState',u.cleanup_state) FROM multipart_source s JOIN multipart_upload u ON u.logical_upload_id=s.upload_id WHERE s.upload_id=$1 AND s.source_id=$2",&[&logical,&h.sources[1].0]).await.unwrap().get(0);
	assert_eq!(preserved["phase"], "cleanup_unknown");
	assert_eq!(preserved["hasNativeId"], false);
	assert_eq!(preserved["cleanupState"], "pending");
	let after = control_json("stats", json!({"route":"B"})).await;
	assert_eq!(
		stats["operations"]["abort"], after["operations"]["abort"],
		"the service cannot guess either same-Key ID"
	);
	for id in [&foreign, &own] {
		h.sources[1]
			.1
			.client
			.list_parts()
			.bucket("local-b")
			.key(&target.key)
			.upload_id(id)
			.send()
			.await
			.unwrap();
		// Both are owned by this test, but deliberately foreign/unknown to Hydra.
		h.sources[1]
			.1
			.client
			.abort_multipart_upload()
			.bucket("local-b")
			.key(&target.key)
			.upload_id(id)
			.send()
			.await
			.unwrap();
		assert_eq!(
			h.sources[1]
				.1
				.client
				.list_parts()
				.bucket("local-b")
				.key(&target.key)
				.upload_id(id)
				.send()
				.await
				.unwrap_err()
				.code(),
			Some("NoSuchUpload")
		);
	}
	let manifest_path = std::path::PathBuf::from(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap());
	let journal: Value = serde_json::from_slice(&std::fs::read(manifest_path.parent().unwrap().join("native-create-receipts.json")).unwrap()).unwrap();
	assert!(journal.as_array().unwrap().iter().any(|e| e["uploadId"] == own && e["path"] == path));
	for (_, native) in &h.sources {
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
	h.cleanup_target(&target).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":(["unknown-own-id","foreign-same-key","harness-owned-cleanup"].map(|v|json!({"id":format!("T10-CLEAN-02:{v}"),"pass":true,"durableUnknown":preserved,"oracleReceipt":receipt,"foreignPreservedBeforeExactHarnessAbort":true,"serviceOutcomeResolved":false})))})
	);
	h.f.stop().await;
}
