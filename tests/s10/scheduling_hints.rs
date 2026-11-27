use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
};
use aws_sdk_s3::{config::Credentials, error::ProvideErrorMetadata};
use serde_json::json;
use std::time::{Duration, Instant};
use time::{OffsetDateTime, format_description::well_known::Rfc2822};

#[tokio::test]
async fn t10_sched_03_hints_and_bad_input_are_distinct() {
	for (index, variant) in ["seconds", "date", "past", "malformed", "huge"].into_iter().enumerate() {
		let h = Harness::new(2).await;
		let target = h.target(0, "put").await;
		let now = OffsetDateTime::now_utc();
		let hint = match variant {
			"seconds" => "3".to_owned(),
			"date" => (now + time::Duration::seconds(20)).format(&Rfc2822).unwrap(),
			"past" => (now - time::Duration::seconds(20)).format(&Rfc2822).unwrap(),
			"malformed" => "invalid hint".to_owned(),
			_ => "18446744073709551615".to_owned(),
		};
		let path = format!("/local-a/{}", target.key);
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"status","status":429,"retryAfter":hint,"method":"GET","path":path}})
			)
			.await,
			200
		);
		let started = Instant::now();
		h.clients[index % 2]
			.get_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap();
		let row =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT extract(epoch FROM retry_at-clock_timestamp())::double precision*1000,strikes FROM source_backpressure WHERE source_id=$1",
					&[&h.sources[0].0],
				)
				.await
				.unwrap();
		let remaining = row.get::<_, f64>(0);
		assert_eq!(row.get::<_, i32>(1), 1);
		match variant {
			"seconds" => assert!(remaining > 2000. && remaining <= 3250.),
			"date" => assert!(remaining > 15000. && remaining <= 20250.),
			"huge" => assert!(remaining > 86_390_000. && remaining <= 86_400_250.),
			_ => assert!(remaining > 0. && remaining <= 1250.),
		};
		if variant == "seconds" {
			let before = control_json("stats", json!({"route":"A"})).await;
			for owner in 0..h.clients.len() {
				h.clients[owner]
					.get_object()
					.bucket(h.bucket.to_string())
					.key(&target.key)
					.send()
					.await
					.unwrap()
					.body
					.collect()
					.await
					.unwrap();
			}
			let after = control_json("stats", json!({"route":"A"})).await;
			assert_eq!(before["operations"]["get"], after["operations"]["get"]);
			// Wait for the observed deadline, not a randomly chosen race delay.
			let due =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT extract(epoch FROM retry_at-clock_timestamp())::double precision*1000 FROM source_backpressure WHERE source_id=$1",
						&[&h.sources[0].0],
					)
					.await
					.unwrap()
					.get::<_, f64>(0);
			tokio::time::sleep(Duration::from_millis(due.max(0.).ceil() as u64 + 5)).await;
			h.clients[1]
				.get_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.send()
				.await
				.unwrap()
				.body
				.collect()
				.await
				.unwrap();
			assert!(started.elapsed() >= Duration::from_secs(3));
			let after = control_json("stats", json!({"route":"A"})).await;
			assert_eq!(after["operations"]["get"].as_u64().unwrap(), before["operations"]["get"].as_u64().unwrap() + 1);
			println!(
				"p10_evidence: {}",
				json!({"pass":true,"variants":[{"id":"T10-SCHED-03:real-3s","pass":true,"elapsedMs":started.elapsed().as_millis(),"earlyNativeRequests":0}]})
			);
		}
		println!(
			"p10_evidence: {}",
			json!({"pass":true,"variants":[{"id":format!("T10-SCHED-03:{variant}"),"pass":true,"remainingMs":remaining,"capMs":86400000}]})
		);
		h.cleanup_target(&target).await;
		h.f.stop().await;
	}
	let h = Harness::new(2).await;
	let target = h.target(0, "put").await;
	let before = control_json("stats", json!({"route":"A"})).await;
	let wrong = h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(&target.key)
		.content_md5("AAAAAAAAAAAAAAAAAAAAAA==")
		.body(b"wrong body checksum".to_vec().into())
		.send()
		.await
		.unwrap_err();
	assert_eq!(wrong.code(), Some("BadDigest"));
	let bad = aws_sdk_s3::Client::from_conf(
		h.clients[1]
			.config()
			.to_builder()
			.credentials_provider(Credentials::new(
				h.keys["sensitive"]["accessKeyId"].as_str().unwrap(),
				"wrong-synthetic-client-secret",
				None,
				None,
				"negative-fixture",
			))
			.build(),
	);
	assert_eq!(
		bad.get_object().bucket(h.bucket.to_string()).key(&target.key).send().await.unwrap_err().code(),
		Some("SignatureDoesNotMatch")
	);
	let after = control_json("stats", json!({"route":"A"})).await;
	assert_eq!(before["requests"], after["requests"]);
	let count: i64 =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM source_backpressure WHERE strikes>0", &[])
			.await
			.unwrap()
			.get(0);
	assert_eq!(count, 0);
	h.cleanup_target(&target).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-SCHED-03:bad-input","pass":true,"nativeDispatches":0,"sourceHealthFailures":0}]})
	);
	h.f.stop().await;
}
