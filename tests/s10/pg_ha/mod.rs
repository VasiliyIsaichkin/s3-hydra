use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json, tcp},
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;
mod asynchronous;
mod rejected_configs;

async fn status(port: u16, path: &str) -> u16 {
	let Ok(mut socket) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await else {
		return 0;
	};
	if socket
		.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes())
		.await
		.is_err()
	{
		return 0;
	}
	let mut text = String::new();
	let read = tokio::time::timeout(Duration::from_secs(1), socket.take(16384).read_to_string(&mut text)).await;
	if !matches!(read, Ok(Ok(_))) {
		return 0;
	}
	text.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(0)
}

fn evidence(ids: &[&str], facts: Value) {
	let variants: Vec<_> = ids.iter().map(|id| json!({"id":id,"pass":true,"facts":facts})).collect();
	println!("p10_evidence: {}", json!({"pass":true,"variants":variants}));
}

async fn wait_object(h: &Harness, key: &str, expected: &[u8]) {
	let mut last = json!({"state":"not_polled"});
	let result = tokio::time::timeout(Duration::from_secs(20), async {
		loop {
			let value = h.clients[1].get_object().bucket(h.bucket.to_string()).key(key).send().await;
			match value {
				Ok(value) => {
					let body = value.body.collect().await.unwrap().into_bytes();
					last = json!({"state":"body","bytes":body.len(),"expectedBytes":expected.len(),"matches":body.as_ref()==expected});
					if body.as_ref() == expected {
						break;
					}
				}
				Err(error) => {
					last = json!({"state":"error","code":error.code(),"status":error.raw_response().map(|r|r.status().as_u16())});
				}
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	})
	.await;
	assert!(result.is_ok(), "same logical object must become readable after PG reconnect: {last}");
}

#[tokio::test]
async fn t10_pg_ha_scenario() {
	let h = Harness::new(2).await;
	assert_eq!(h.manifest["profile"], "pg-ha", "real physical standby profile is mandatory");
	if h.manifest["pgHa"]["mode"] == "async" {
		asynchronous::run(h).await;
		return;
	}
	assert_eq!(h.manifest["pgHa"]["mode"], "sync", "async scenarios have separate owned runs");
	let primary = control_json("pg-ha/status", json!({"role":"primary"})).await;
	let standby = control_json("pg-ha/status", json!({"role":"standby"})).await;
	assert_eq!(primary["recovery"], false);
	assert_eq!(standby["recovery"], true);
	assert_eq!(primary["systemId"], standby["systemId"]);
	rejected_configs::invalid(&h).await;
	assert!(
		primary["replication"]
			.as_array()
			.unwrap()
			.iter()
			.any(|r| r["application"] == "hydra_standby" && r["sync"] == "sync")
	);
	assert_eq!(
		control("pg-ha/check-fence", json!({})).await,
		409,
		"an alive old writer fails the actual promotion guard"
	);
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
	tcp("PG", false).await;
	for owner in 0..2 {
		let ops = h.manifest["ports"]["hydra"][owner]["operations"].as_u64().unwrap() as u16;
		assert_eq!(status(ops, "/livez").await, 200);
		assert_eq!(status(ops, "/readyz").await, 503);
		let failed = tokio::time::timeout(
			Duration::from_secs(7),
			h.clients[owner].get_object().bucket(h.bucket.to_string()).key(&target.key).send(),
		)
		.await;
		assert!(failed.is_ok_and(|r| r.is_err()), "no cached S3 serving while PG is unreachable");
	}
	tcp("PG", true).await;
	wait_object(&h, &target.key, b"previous-crash-object").await;
	evidence(
		&["T10-PG-01:before-prepare", "T10-PG-01:same-writer-return"],
		json!({"cachedIoBlocked":true,"writerChanged":false}),
	);

	// Hold the native receipt, then stop the real synchronous standby before its PG commit.
	let barrier = Uuid::new_v4().to_string();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"response-barrier","barrier":barrier,"method":"PUT","path":format!("/local-a/{}",target.key)}})
		)
		.await,
		200
	);
	tcp("edge-B", false).await;
	let sdk = h.clients[0].clone();
	let request = target.clone();
	let bucket = h.bucket;
	let pending = tokio::spawn(async move { request.send(&sdk, bucket).await });
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
	let operation = h.operation(&target.key).await.unwrap();
	// Keep the other source's rejection durable before losing PG. A disconnected
	// request without a receipt is a separate unknown-outcome quarantine case.
	tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			let terminal: bool =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT EXISTS(SELECT 1 FROM mutation_attempt WHERE operation_id=$1 AND source_id=$2 AND request_phase='rejected')",
						&[&operation, &h.sources[1].0],
					)
					.await
					.unwrap()
					.get(0);
			if terminal {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("the refused secondary request must have its terminal receipt before PG loss");
	assert_eq!(control("pg-ha/standby", json!({"enabled":false})).await, 200);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
	let wait=tokio::time::timeout(Duration::from_secs(4),async{loop{
		let yes:bool=h.f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM mutation_attempt m JOIN pg_stat_activity a ON a.backend_xid::text=m.xmax::text WHERE m.operation_id=$1 AND m.source_id=$2 AND a.wait_event='SyncRep')",&[&operation,&h.sources[0].0]).await.unwrap().get(0);
		if yes{break;}tokio::task::yield_now().await;
	}}).await;
	let no_ack = !pending.is_finished();
	// Lose precisely this COMMIT reply, then restore the same writer and physical standby.
	tcp("PG", false).await;
	let standby_return = control("pg-ha/standby", json!({"enabled":true})).await;
	tcp("PG", true).await;
	assert_eq!(standby_return, 200);
	assert!(wait.is_ok() && no_ack, "local synchronous COMMIT waits without a false ACK");
	assert!(tokio::time::timeout(Duration::from_secs(6), pending).await.unwrap().unwrap().is_err());
	assert_eq!(control("restart", json!({"index":0,"hard":true})).await, 200);
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp()-interval '1 second' WHERE operation_id=$1 AND phase<>'committed'",
			&[&operation],
		)
		.await
		.unwrap();
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	tcp("edge-B", true).await;
	wait_object(&h, &target.key, &target.bytes).await;
	h.wait_copies(&target.key, 2).await;
	evidence(
		&["T10-PG-01:commit-network-loss", "T10-PG-03:standby-down", "T10-PG-03:standby-return"],
		json!({"operationId":operation,"clientAck":false,"syncRepObserved":true,"sameWriterRecovered":true}),
	);

	let mut ledger = Vec::new();
	for owner in 0..2 {
		for index in 0..2 {
			let key = format!("s10-pg-ack-{}", Uuid::new_v4());
			let bytes = format!("sync-ack-owner{owner}-{index}").into_bytes();
			let ack = h.clients[owner]
				.put_object()
				.bucket(h.bucket.to_string())
				.key(&key)
				.body(bytes.clone().into())
				.send()
				.await
				.unwrap();
			let id: Uuid =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT o.id FROM operation o JOIN object_head h ON h.head_revision_id=o.result_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2",
						&[&h.bucket, &key.as_bytes()],
					)
					.await
					.unwrap()
					.get(0);
			ledger.push((key, bytes, id, ack.e_tag().unwrap().to_owned()));
		}
	}
	let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
		.join(".local/results")
		.join(h.manifest["runId"].as_str().unwrap())
		.join("pg-client-ledger.json");
	std::fs::write(
		&file,
		serde_json::to_vec_pretty(
			&ledger
				.iter()
				.map(|(key, bytes, id, etag)| json!({"key":key,"expectedBytes":bytes,"operationId":id,"etag":etag,"acknowledged":true}))
				.collect::<Vec<_>>(),
		)
		.unwrap(),
	)
	.unwrap();
	let start = Instant::now();
	let promotion = control_json("pg-ha/promote", json!({"historyLost":false})).await;
	assert_eq!(promotion["oldWriterFenced"], true);
	assert_eq!(promotion["after"]["recovery"], false);
	assert_eq!(control("pg-ha/check-fence", json!({})).await, 200);
	let mut rto = None;
	for (key, bytes, id, _) in &ledger {
		wait_object(&h, key, bytes).await;
		rto.get_or_insert(start.elapsed().as_millis());
		let durable: bool =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT EXISTS(SELECT 1 FROM operation WHERE id=$1 AND result_revision_id IS NOT NULL)", &[id])
				.await
				.unwrap()
				.get(0);
		assert!(durable, "every pre-fault acknowledged operation must survive synchronous promotion");
	}
	for owner in 0..2 {
		let ops = h.manifest["ports"]["hydra"][owner]["operations"].as_u64().unwrap() as u16;
		assert_eq!(status(ops, "/readyz").await, 200);
		let key = format!("s10-after-promotion-{}", Uuid::new_v4());
		h.clients[owner]
			.put_object()
			.bucket(h.bucket.to_string())
			.key(&key)
			.body(b"new-writer-ack".to_vec().into())
			.send()
			.await
			.unwrap();
		h.clients[owner].delete_object().bucket(h.bucket.to_string()).key(&key).send().await.unwrap();
	}
	evidence(
		&["T10-PG-02:sync-promotion", "T10-PG-02:fencing-required"],
		json!({"promotion":promotion,"ackIds":ledger.iter().map(|(_,_,id,_)|id).collect::<Vec<_>>(),"lostAckCount":0,"rtoMs":rto.unwrap()}),
	);
	for (key, _, _, _) in ledger {
		h.clients[0].delete_object().bucket(h.bucket.to_string()).key(&key).send().await.unwrap();
	}
	h.cleanup_target(&target).await;
	h.f.stop().await;
}
