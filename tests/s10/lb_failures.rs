use crate::{
	data,
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
};
use serde_json::json;

#[tokio::test]
async fn t10_lb_04_complete_reply_loss_is_not_replayed() {
	let h = Harness::new(2).await;
	let target = h.target(0, "complete").await;
	let path = format!("/{}/{}", h.bucket, target.key);
	assert_eq!(control("front-mode", json!({"enabled":true})).await, 200);
	for index in 0..2 {
		assert_eq!(
			control(
				"front/fault",
				json!({"index":index,"fault":{"kind":"lost-response-after-commit","method":"POST","path":path}})
			)
			.await,
			200
		);
	}
	let sdk = data::lb_client(&h.f, &h.keys, h.bucket);
	assert!(target.send(&sdk, h.bucket).await.is_err());
	let mut received = 0;
	for index in 0..2 {
		let stats = control_json("front/stats", json!({"index":index})).await;
		received += stats["watchedPaths"][&path]["POST"].as_u64().unwrap_or(0);
		assert_eq!(control("front/fault/clear", json!({"index":index})).await, 200);
	}
	assert_eq!(received, 1);
	assert_eq!(control("front-mode", json!({"enabled":false})).await, 200);
	let got = sdk.get_object().bucket(h.bucket.to_string()).key(&target.key).send().await.unwrap();
	assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), target.bytes);
	let repeat = target.send(&sdk, h.bucket).await.unwrap();
	assert!(repeat["etag"].is_string());
	assert_eq!(
		h.count(&target.key, "object_revision").await,
		2,
		"complete retry returns receipt rather than a third revision"
	);
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-LB-04:complete-lost-reply","pass":true,"frontendDispatches":received,"revisions":2,"idempotentCompleteRetry":true}]})
	);
	h.cleanup_target(&target).await;
	h.f.stop().await;
}
