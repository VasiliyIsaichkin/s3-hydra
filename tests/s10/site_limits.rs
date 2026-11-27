use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
	versioned,
};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t10_work_07_four_processes_share_throttle_and_recovery() {
	let h = Harness::new(2).await;
	assert_eq!(h.clients.len(), 4, "owned N4 fixture is mandatory");
	let target = h.target(0, "put").await;
	for client in &h.clients {
		assert_eq!(
			client
				.get_object()
				.bucket(h.bucket.to_string())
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
			b"previous-crash-object"
		);
	}
	let path = format!("/local-a/{}", target.key);
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":429,"retryAfter":"30","method":"GET","path":path}})
		)
		.await,
		200
	);
	h.clients[0]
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
	let before = control_json("stats", json!({"route":"A"})).await;
	futures_util::stream::iter(0..32)
		.for_each_concurrent(32, |n| {
			let h = &h;
			let key = &target.key;
			async move {
				assert_eq!(
					h.clients[n % 4]
						.get_object()
						.bucket(h.bucket.to_string())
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
		})
		.await;
	let after = control_json("stats", json!({"route":"A"})).await;
	assert_eq!(
		after["operations"]["get"], before["operations"]["get"],
		"four hot caches must not multiply source dispatch during Retry-After"
	);
	let source = h.sources[0].0;
	h.f.owner
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE source_backpressure SET epoch=epoch+1,retry_at=clock_timestamp(),next_dispatch_at=clock_timestamp(),spacing_ms=5000 WHERE source_id=$1",
			&[&source],
		)
		.await
		.unwrap();
	let barrier = Uuid::new_v4().to_string();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"response-barrier","method":"GET","path":path,"barrier":barrier}})
		)
		.await,
		200
	);
	let client = h.clients[0].clone();
	let key = target.key.clone();
	let bucket = h.bucket;
	let pending = tokio::spawn(async move {
		client
			.get_object()
			.bucket(bucket.to_string())
			.key(key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
	});
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
	let held = control_json("stats", json!({"route":"A"})).await;
	futures_util::stream::iter(1..4)
		.for_each_concurrent(3, |n| {
			let h = &h;
			let key = &target.key;
			async move {
				assert_eq!(
					h.clients[n]
						.get_object()
						.bucket(h.bucket.to_string())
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
		})
		.await;
	assert_eq!(
		control_json("stats", json!({"route":"A"})).await["operations"]["get"],
		held["operations"]["get"],
		"one site-wide recovery claim, rather than four independent timers"
	);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
	assert_eq!(pending.await.unwrap().as_ref(), b"previous-crash-object");
	let row =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT strikes,successes,spacing_ms FROM source_backpressure WHERE source_id=$1", &[&source])
			.await
			.unwrap();
	assert!(row.get::<_, i32>(0) > 0);
	assert_eq!(row.get::<_, i32>(1), 1);
	assert_eq!(row.get::<_, i32>(2), 2500);
	let mut progress = vec![2500];
	for n in 1..16 {
		h.f.owner
			.get()
			.await
			.unwrap()
			.execute(
				"UPDATE source_backpressure SET epoch=epoch+1,retry_at=clock_timestamp(),next_dispatch_at=clock_timestamp() WHERE source_id=$1",
				&[&source],
			)
			.await
			.unwrap();
		h.clients[n % 4]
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
		let spacing: i32 =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT spacing_ms FROM source_backpressure WHERE source_id=$1", &[&source])
				.await
				.unwrap()
				.get(0);
		progress.push(spacing);
	}
	assert!(progress.windows(2).all(|v| v[1] <= v[0]));
	assert_eq!(progress.last(), Some(&0));
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	h.cleanup_target(&target).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-WORK-07:n4-throttle","pass":true,"instances":4,"concurrentReads":32,"extraNativePrimaryCallsDuringCooldown":0},{"id":"T10-WORK-07:recovery-burst","pass":true,"siteClaims":1,"spacingProgressMs":progress,"clockControl":"owned PG epoch/deadline advancement between explicit success observations"}]})
	);
	h.f.stop().await;
}

#[tokio::test]
async fn t10_work_07_observer_ceiling_is_shared_by_four_processes() {
	let h = Harness::new(0).await;
	assert_eq!(h.clients.len(), 4);
	let fg = Box::pin(versioned::unversioned_sources(&h.f, h.bucket)).await;
	h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key("foreground-photo")
		.body(vec![31; 65536].into())
		.send()
		.await
		.unwrap();
	h.wait_copies("foreground-photo", 2).await;
	let b1 = h.f.bucket().await;
	let b2 = h.f.bucket().await;
	let first = Box::pin(versioned::unversioned_sources(&h.f, b1)).await;
	let second = Box::pin(versioned::unversioned_sources(&h.f, b2)).await;
	for index in 0..4 {
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	}
	let admin = h.f.login().await;
	for (bucket, pair) in [(b1, &first), (b2, &second)] {
		for (source, _) in pair {
			let path = format!("/buckets/{bucket}/sources/{source}");
			for enabled in [false, true] {
				let old = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
				assert_eq!(
					h.f.call("PATCH", &path, json!({"observeExternal":enabled}), &admin, old.body["revision"].as_str(), None)
						.await
						.status,
					200
				);
			}
		}
	}
	for (route, (_, native)) in [("A", &first[0]), ("B", &first[1])] {
		assert_eq!(
			control(
				"metadata-fixture",
				json!({"route":route,"metadata":{"bucket":native.descriptor.bucket,"count":2001}})
			)
			.await,
			200
		);
	}
	let all: Vec<Uuid> = first.iter().chain(second.iter()).map(|(id, _)| *id).collect();
	let db = h.f.state.pool.get().await.unwrap();
	db.execute(
		"UPDATE observation_checkpoint SET next_run_at=clock_timestamp()+interval '1 day' WHERE source_id=ANY($1)",
		&[&all],
	)
	.await
	.unwrap();
	drop(db);
	for index in 0..4 {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	let a = Uuid::new_v4().to_string();
	let b = Uuid::new_v4().to_string();
	for (route, barrier) in [("A", &a), ("B", &b)] {
		assert_eq!(
			control(
				"fault",
				json!({"route":route,"fault":{"kind":"barrier","method":"GET","queryKey":"continuation-token","barrier":barrier}})
			)
			.await,
			200
		);
	}
	// All four processes are ready before any held scan starts. Sequential
	// eligibility places the second scan on another available observer worker.
	for ((source, _), (route, barrier)) in first.iter().zip([("A", &a), ("B", &b)]) {
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.execute(
				"UPDATE observation_checkpoint SET next_run_at=clock_timestamp()-interval '4 seconds' WHERE source_id=$1",
				&[source],
			)
			.await
			.unwrap();
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT pg_notify('hydra_observer','owned-fixture-due')", &[])
			.await
			.unwrap();
		assert_eq!(control("barrier/wait", json!({"route":route,"barrier":barrier})).await, 200);
	}
	let waiting: Vec<Uuid> = second.iter().map(|(id, _)| *id).collect();
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE observation_checkpoint SET next_run_at=clock_timestamp()-interval '2 seconds' WHERE source_id=ANY($1)",
			&[&waiting],
		)
		.await
		.unwrap();
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT pg_notify('hydra_observer','owned-fixture-due')", &[])
		.await
		.unwrap();
	let row =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*),count(DISTINCT lease_owner) FROM observation_checkpoint WHERE source_id=ANY($1) AND lease_until>clock_timestamp()",
				&[&all],
			)
			.await
			.unwrap();
	assert_eq!(row.get::<_, i64>(0), 2);
	assert_eq!(row.get::<_, i64>(1), 2);
	futures_util::stream::iter(0..4)
		.for_each_concurrent(4, |n| {
			let h = &h;
			async move {
				assert_eq!(
					h.clients[n]
						.get_object()
						.bucket(h.bucket.to_string())
						.key("foreground-photo")
						.send()
						.await
						.unwrap()
						.body
						.collect()
						.await
						.unwrap()
						.into_bytes()
						.as_ref(),
					vec![31; 65536]
				);
			}
		})
		.await;
	let active: i64 =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM observation_checkpoint WHERE source_id=ANY($1) AND lease_until>clock_timestamp()",
				&[&all],
			)
			.await
			.unwrap()
			.get(0);
	assert_eq!(active, 2);
	for (route, barrier) in [("A", &a), ("B", &b)] {
		assert_eq!(control("barrier/release", json!({"route":route,"barrier":barrier})).await, 200);
	}
	tokio::time::timeout(Duration::from_secs(38), async {
		loop {
			let done: bool =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT count(*)=4 AND bool_and(phase='idle' AND baseline_epoch=mode_epoch) FROM observation_checkpoint WHERE source_id=ANY($1)",
						&[&all],
					)
					.await
					.unwrap()
					.get(0);
			if done {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	let rows =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query(
				"SELECT objects_listed,pages,extract(epoch FROM last_success-started_at)::double precision FROM observation_checkpoint WHERE source_id=ANY($1)",
				&[&all],
			)
			.await
			.unwrap();
	let facts: Vec<_> = rows
		.iter()
		.map(|r| json!({"objects":r.get::<_,i64>(0),"pages":r.get::<_,i64>(1),"elapsedSeconds":r.get::<_,f64>(2)}))
		.collect();
	assert_eq!(
		facts
			.iter()
			.filter(|f| f["objects"] == 2001 && f["pages"] == 3 && f["elapsedSeconds"].as_f64().unwrap() >= 2.0)
			.count(),
		2
	);
	for route in ["A", "B"] {
		assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
		assert_eq!(control("metadata-fixture", json!({"route":route,"metadata":null})).await, 200);
	}
	for pair in [&fg, &first, &second] {
		versioned::cleanup(pair).await;
	}
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-WORK-07:site-limits","pass":true,"instances":4,"dueBindings":4,"maxActiveScans":2,"activeOwners":2,"foregroundReads":4,"configuredListPerSecond":1,"scanFacts":facts,"metadataFixture":"LIST-only; no provider throughput claim"}]})
	);
	h.f.stop().await;
}
