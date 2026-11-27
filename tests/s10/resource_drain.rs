use crate::{data, drain::status, scenario::Harness, support::lifecycle::fixture_control::control};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::json;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn draining(port: u16) -> bool {
	let Ok(mut s) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await else {
		return false;
	};
	if s.write_all(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
		.await
		.is_err()
	{
		return false;
	}
	let mut raw = String::new();
	if !matches!(tokio::time::timeout(Duration::from_secs(1), s.read_to_string(&mut raw)).await, Ok(Ok(_))) {
		return false;
	}
	raw.contains("\"lifecycle\":\"draining\"")
}

async fn management_denied(port: u16) -> bool {
	let Ok(mut socket) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await else {
		return true;
	};
	if socket
		.write_all(b"POST /api/v1/users HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
		.await
		.is_err()
	{
		return true;
	}
	let mut raw = String::new();
	match tokio::time::timeout(Duration::from_secs(1), socket.read_to_string(&mut raw)).await {
		Ok(Ok(_)) => raw.is_empty() || raw.starts_with("HTTP/1.1 503"),
		Ok(Err(_)) => true,
		Err(_) => false,
	}
}

#[tokio::test]
async fn t10_drain_04_all_processes_busy_auth_pools_and_safe_lb_failure() {
	let h = Harness::new(1).await;
	let count = h.clients.len();
	let key = "s10-drain-pg-budget";
	h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(key)
		.body(b"bounded".to_vec().into())
		.send()
		.await
		.unwrap();
	let mut held_bodies = Vec::new();
	for index in 0..count {
		let held_key = format!("s10-drain-held-{index}");
		let barrier = format!("drain-pg-{index}");
		assert_eq!(
			control(
				"fault",
				json!({"route":"A","fault":{"kind":"barrier","method":"PUT","path":format!("/local-a/{held_key}"),"barrier":barrier}})
			)
			.await,
			200
		);
		let sdk = h.clients[index].clone();
		let bucket = h.bucket.to_string();
		let held = tokio::spawn(async move {
			sdk.put_object()
				.bucket(bucket)
				.key(&held_key)
				.body(b"drain-verified-input".to_vec().into())
				.send()
				.await
		});
		assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
		held_bodies.push((barrier, held));
	}
	let mut owner = h.f.owner.get().await.unwrap();
	let tx = owner.transaction().await.unwrap();
	tx.batch_execute("SET LOCAL idle_in_transaction_session_timeout='30s'; LOCK TABLE key_material IN ACCESS EXCLUSIVE MODE")
		.await
		.unwrap();
	let mut reads = Vec::new();
	for sdk in &h.clients {
		for _ in 0..16 {
			let sdk = sdk.clone();
			let bucket = h.bucket.to_string();
			reads.push(tokio::spawn(async move { sdk.head_object().bucket(bucket).key(key).send().await }));
		}
	}
	let mut observed = Vec::new();
	let reached = tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			let output = tokio::process::Command::new("bun")
				.arg("tools/lab/p10-pg-blocked.ts")
				.kill_on_drop(true)
				.output()
				.await
				.unwrap();
			assert!(output.status.success());
			let observation: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
			let blocked = observation["authBlocked"].as_u64().unwrap();
			observed.push(
				json!({"blocked":blocked,"finishedClients":reads.iter().filter(|r|r.is_finished()).count(),"expected":h.f.config.config.database.pool.foreground*count}),
			);
			if blocked >= (h.f.config.config.database.pool.foreground * count) as u64 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
	})
	.await;
	assert!(reached.is_ok(), "real auth connections must reach the owned PG lock: {observed:?}");
	let started = Instant::now();
	let stopping = tokio::spawn(async { control("stop-all", json!({})).await });
	for index in 0..count {
		let port = h.manifest["ports"]["hydra"][index]["operations"].as_u64().unwrap() as u16;
		tokio::time::timeout(Duration::from_secs(5), async {
			while !draining(port).await {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.unwrap();
		assert_eq!(status(port, "/livez").await, 200);
		assert!(
			management_denied(h.manifest["ports"]["hydra"][index]["management"].as_u64().unwrap() as u16).await,
			"new management mutation must not be admitted during drain"
		);
	}
	tx.commit().await.unwrap();
	drop(owner);
	for (barrier, held) in held_bodies {
		assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
		let result = held.await.unwrap();
		let journal:serde_json::Value=h.f.state.pool.get().await.unwrap().query_one(
			"SELECT jsonb_agg(jsonb_build_object('key',convert_from(o.key_bytes,'UTF8'),'state',o.state,'revision',o.result_revision_id,'phase',m.request_phase,'receipt',m.native_result IS NOT NULL,'leasePhase',l.phase,'leaseRemainingMs',floor(extract(epoch FROM l.expires_at-clock_timestamp())*1000))) FROM operation o LEFT JOIN mutation_attempt m ON m.operation_id=o.id LEFT JOIN object_lease l ON l.operation_id=o.id WHERE o.bucket_id=$1 AND convert_from(o.key_bytes,'UTF8') LIKE 's10-drain-held-%'",
			&[&h.bucket]).await.unwrap().get(0);
		let observed = json!({"barrier":barrier,"ok":result.is_ok(),"code":result.as_ref().err().and_then(|e|e.code()),"http":result.as_ref().err().and_then(|e|e.raw_response()).map(|r|r.status().as_u16()),"elapsedMs":started.elapsed().as_millis(),"journal":journal});
		println!("p10_drain_diagnostic: {observed}");
		assert!(result.is_ok(), "already verified input must finish after barrier release: {observed}");
	}
	assert_eq!(stopping.await.unwrap(), 200);
	assert!(started.elapsed() < Duration::from_secs(13));
	for read in reads {
		let _ = read.await.unwrap();
	}
	let failed = data::lb_client(&h.f, &h.keys, h.bucket)
		.get_object()
		.bucket(h.bucket.to_string())
		.key(key)
		.send()
		.await
		.unwrap_err();
	assert_eq!(failed.code(), Some("ServiceUnavailable"));
	let raw = failed.raw_response().unwrap();
	assert_eq!(raw.status().as_u16(), 503);
	assert!(raw.headers().get("retry-after").is_some());
	for index in 0..count {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	let mut variants = vec![
		json!({"id":format!("T10-DRAIN-04:{}",if count==1{"n1"}else{"both"}),"pass":true,"instances":count,"elapsedMs":started.elapsed().as_millis(),"busyPool":"foreground/S3-auth","livenessDuringDrain":200,"managementMutationRejected":true}),
	];
	if count == 2 {
		variants.push(json!({"id":"T10-DRAIN-04:pg-pool","pass":true,"authConnectionsBlocked":h.f.config.config.database.pool.foreground*count}));
		variants.push(json!({"id":"T10-LB-04:all-down","pass":true,"status":503,"parsedS3Code":"ServiceUnavailable","retryAfter":true}));
	}
	println!("p10_evidence: {}", json!({"pass":true,"variants":variants}));
	h.sources[0].1.client.delete_object().bucket("local-a").key(key).send().await.unwrap();
	for index in 0..count {
		h.sources[0]
			.1
			.client
			.delete_object()
			.bucket("local-a")
			.key(format!("s10-drain-held-{index}"))
			.send()
			.await
			.unwrap();
	}
	h.f.stop().await;
}
