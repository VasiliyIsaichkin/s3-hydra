use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
};
use serde_json::json;

#[tokio::test]
async fn t10_sched_02_complete_xml_error_controls_source_once() {
	for (index, (variant, status, code)) in [
		("xml-internal", 200, "InternalError"),
		("xml-slowdown", 200, "SlowDown"),
		("single-feedback", 503, "SlowDown"),
	]
	.into_iter()
	.enumerate()
	{
		let h = Harness::new(1).await;
		h.multipart_controls().await;
		let target = h.target(index % 2, "complete").await;
		let path = format!("/local-a/{}", target.key);
		assert_eq!(control("fault",json!({"route":"A","fault":{"kind":if status==200{"embedded-error"}else{"status"},"status":status,"errorCode":code,"retryAfter":"3","method":"POST","queryKey":"uploadId","path":path}})).await,200);
		let result = target.send(&h.clients[index % 2], h.bucket).await;
		assert!(result.is_err(), "HTTP success with XML Error must not acknowledge the object");
		let stats = control_json("stats", json!({"route":"A"})).await;
		assert_eq!(stats["watchedPaths"][&path]["POST"], 1);
		let events = control_json("events", json!({"route":"A"})).await;
		assert!(
			events
				.as_array()
				.unwrap()
				.iter()
				.any(|e| e["event"] == "controlled_xml_error" && e["status"] == status && e["code"] == code)
		);
		let row =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query_opt(
					"SELECT strikes,last_status,spacing_ms,retry_at>clock_timestamp(),successes,last_error_code FROM source_backpressure WHERE source_id=$1",
					&[&h.sources[0].0],
				)
				.await
				.unwrap();
		assert!(row.is_some(), "modeled Complete error inside HTTP200 must produce source feedback");
		let row = row.unwrap();
		assert_eq!(row.get::<_, i32>(0), 1, "one response must not be penalized twice");
		assert_eq!(row.get::<_, i32>(1), status);
		assert!(row.get::<_, i32>(2) > 0);
		assert!(row.get::<_, bool>(3));
		assert_eq!(row.get::<_, i32>(4), 0);
		assert_eq!(row.get::<_, Option<String>>(5).as_deref(), Some(code));
		let admin = h.f.login().await;
		let status_dto =
			h.f.call("GET", &format!("/sources/{}", h.sources[0].0), serde_json::Value::Null, &admin, None, None)
				.await;
		assert_eq!(status_dto.status, 200);
		assert_eq!(status_dto.body["backpressure"]["lastHttpStatus"], status);
		assert_eq!(status_dto.body["backpressure"]["lastErrorCode"], code);
		let raw = h.sources[0]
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
		assert_eq!(raw.as_ref(), b"previous-crash-object");
		assert_eq!(h.count(&target.key, "object_revision").await, 1);
		let operation = h.operation(&target.key).await.unwrap();
		let phases: Vec<String> =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query("SELECT request_phase FROM mutation_attempt WHERE operation_id=$1", &[&operation])
				.await
				.unwrap()
				.iter()
				.map(|r| r.get(0))
				.collect();
		assert!(
			phases.iter().any(|p| p == "publish_dispatched"),
			"unknown physical outcome must remain journaled"
		);
		assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
		h.cleanup_target(&target).await;
		println!(
			"p10_evidence: {}",
			json!({"pass":true,"variants":[{"id":format!("T10-SCHED-02:{variant}"),"pass":true,"httpStatus":status,"xmlCode":code,"strikes":1,"nativeDispatches":1,"clientAck":false,"operationId":operation,"durablePhases":phases,"harnessCleanup":"exact test target; not resolution of the unknown native outcome"}]})
		);
		h.f.stop().await;
	}
}
