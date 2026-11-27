use super::{
	control::{control, control_json},
	data,
	support::Fixture,
	versioned,
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

/// Wait for every owned data upstream to re-enter LB after the liveness-only restart.
/// Anonymous root probes end at S3 authentication and never call native S3.
async fn wait_data_ingress() {
	let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let run = uuid::Uuid::parse_str(manifest["runId"].as_str().unwrap()).unwrap().to_string();
	let output = tokio::time::timeout(
		std::time::Duration::from_secs(10),
		tokio::process::Command::new("bun")
			.arg("tools/lab/ingress-ready.ts")
			.arg(run)
			.stdin(std::process::Stdio::null())
			.stdout(std::process::Stdio::piped())
			.stderr(std::process::Stdio::piped())
			.kill_on_drop(true)
			.output(),
	)
	.await
	.unwrap()
	.unwrap();
	assert!(output.status.success(), "all owned LB upstreams must reach S3 auth after restart");
	let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
	assert_eq!(result["ready"], true);
}

#[tokio::test]
async fn t09_throttle_feedback_storage_failure_recovers_and_restart_keeps_cooldown() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-throttle-state-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"persist-throttle".to_vec().into())
		.send()
		.await
		.unwrap();
	versioned::settled(&f, bucket).await;
	f.owner
		.get()
		.await
		.unwrap()
		.batch_execute("REVOKE INSERT,UPDATE ON source_backpressure FROM hydra_runtime")
		.await
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":429,"retryAfter":"30","method":"GET","path":format!("/{}/{key}",sources[0].1.descriptor.bucket)}})
		)
		.await,
		200
	);
	assert_eq!(
		sdk.get_object()
			.bucket(bucket.to_string())
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
			.as_ref(),
		b"persist-throttle"
	);
	let absent: i64 = f
		.owner
		.get()
		.await
		.unwrap()
		.query_one("SELECT count(*) FROM source_backpressure WHERE source_id=$1", &[&sources[0].0])
		.await
		.unwrap()
		.get(0);
	assert_eq!(absent, 0, "the negative storage control must actually reject feedback");
	f.owner
		.get()
		.await
		.unwrap()
		.batch_execute("GRANT INSERT,UPDATE ON source_backpressure TO hydra_runtime; SELECT pg_notify('hydra_source_backpressure','fixture-restored')")
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			let saved: bool = f
				.owner
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM source_backpressure WHERE source_id=$1 AND strikes>0 AND retry_at>clock_timestamp())",
					&[&sources[0].0],
				)
				.await
				.unwrap()
				.get(0);
			if saved {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("pending feedback must retry after the notification rather than strand a local-only epoch");
	super::support::lifecycle::control("stop").await;
	super::support::lifecycle::control("restart").await;
	wait_data_ingress().await;
	let before = control_json("stats", json!({"route":"A"})).await;
	for _ in 0..4 {
		assert_eq!(
			sdk.get_object()
				.bucket(bucket.to_string())
				.key(&key)
				.send()
				.await
				.unwrap()
				.body
				.collect()
				.await
				.unwrap()
				.into_bytes()
				.as_ref(),
			b"persist-throttle"
		);
	}
	let after = control_json("stats", json!({"route":"A"})).await;
	assert_eq!(
		before["operations"]["get"], after["operations"]["get"],
		"both restarted instances inherit the persisted cooldown"
	);
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}
