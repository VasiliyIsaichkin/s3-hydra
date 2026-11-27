use super::{evidence, status, wait_object};
use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Instant;
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize)]
struct Ack {
	key: String,
	expected_bytes: Vec<u8>,
	operation_id: Uuid,
	etag: String,
	acknowledged: bool,
}

async fn ack(h: &Harness, owner: usize, key: String, bytes: Vec<u8>) -> Ack {
	let result = h.clients[owner]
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
	Ack {
		key,
		expected_bytes: bytes,
		operation_id: id,
		etag: result.e_tag().unwrap().into(),
		acknowledged: true,
	}
}

fn save(h: &Harness, ledger: &[Ack]) {
	let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
		.join(".local/results")
		.join(h.manifest["runId"].as_str().unwrap())
		.join("pg-client-ledger.json");
	std::fs::write(path, serde_json::to_vec_pretty(ledger).unwrap()).unwrap();
}

pub(super) async fn run(h: Harness) {
	let loss = h.manifest["pgHa"]["lossCase"].as_bool().unwrap_or(false);
	let admin = h.f.login().await;
	let credential: Uuid =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT credential_id FROM source_connection WHERE id=$1", &[&h.sources[0].0])
			.await
			.unwrap()
			.get(0);
	let credential_path = format!("/credentials/{credential}");
	let current = h.f.call("GET", &credential_path, Value::Null, &admin, None, None).await;
	assert_eq!(
		h.f.call(
			"POST",
			&format!("{credential_path}/reveal"),
			json!({"reason":"owned pre-loss control"}),
			&admin,
			current.body["revision"].as_str(),
			None
		)
		.await
		.status,
		200
	);
	let key = format!("s10-crash-{}", Uuid::new_v4());
	let base = ack(&h, 0, key.clone(), b"async-caught-up-base".to_vec()).await;
	h.wait_copies(&key, 2).await;
	let mut ledger = vec![base.clone()];
	save(&h, &ledger);
	let initial = control_json("pg-ha/wait-replay", json!({})).await;
	if loss {
		let disconnected = control_json("pg-ha/disconnect", json!({})).await;
		assert_eq!(disconnected["replayState"], "paused");
		ledger.push(ack(&h, 0, key.clone(), b"acknowledged-async-tail-overwrite".to_vec()).await);
		save(&h, &ledger);
		ledger.push(ack(&h, 1, format!("s10-crash-{}", Uuid::new_v4()), b"acknowledged-async-tail-new".to_vec()).await);
		save(&h, &ledger);
		let stopped = control_json("pg-ha/status", json!({"role":"standby"})).await;
		assert_eq!(
			stopped["receiveLsn"], disconnected["receiveLsn"],
			"tail must not reach the disconnected receiver"
		);
	} else {
		for owner in 0..2 {
			ledger.push(
				ack(
					&h,
					owner,
					format!("s10-crash-{}", Uuid::new_v4()),
					format!("async-caught-up-owner{owner}").into_bytes(),
				)
				.await,
			);
			save(&h, &ledger);
		}
	}
	for owner in 0..2 {
		assert_eq!(control("stop", json!({"index":owner})).await, 200);
	}
	if loss {
		assert_eq!(
			control(
				"configure-runtime",
				json!({"build":"debug","listPerSecond":1,"recoveryEpoch":1,"historyLost":true})
			)
			.await,
			200
		);
		for (route, bucket) in [("A", "local-a"), ("B", "local-b")] {
			assert_eq!(
				control(
					"fault",
					json!({"route":route,"fault":{"kind":"delay","delayMs":0,"method":"GET","path":format!("/{bucket}/{key}")}})
				)
				.await,
				200
			);
		}
	} else {
		control_json("pg-ha/wait-replay", json!({})).await;
	}
	let start = Instant::now();
	let promoted = control_json("pg-ha/promote", json!({"historyLost":loss})).await;
	assert_eq!(promoted["oldWriterFenced"], true);
	assert_eq!(promoted["after"]["recovery"], false);
	for owner in 0..2 {
		assert_eq!(control("restart", json!({"index":owner})).await, 200);
	}
	if loss {
		let mut lost = Vec::new();
		for record in &ledger[1..] {
			let exists: bool =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one("SELECT EXISTS(SELECT 1 FROM operation WHERE id=$1)", &[&record.operation_id])
					.await
					.unwrap()
					.get(0);
			if !exists {
				lost.push(record.operation_id);
			}
		}
		assert!(!lost.is_empty(), "actual external ACK ledger must prove a lost tail, not a synthetic RPO claim");
		let gate: Value =
			h.f.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one(
					"SELECT jsonb_build_object('epoch',epoch,'required',recovery_required,'reason',reason) FROM database_recovery",
					&[],
				)
				.await
				.unwrap()
				.get(0);
		assert_eq!(gate["epoch"], 1);
		assert_eq!(gate["required"], true);
		super::rejected_configs::old_epoch(&h, &key).await;
		for (owner, client) in h.clients.iter().enumerate() {
			assert_eq!(
				client
					.head_object()
					.bucket(h.bucket.to_string())
					.key(&key)
					.send()
					.await
					.unwrap_err()
					.raw_response()
					.unwrap()
					.status()
					.as_u16(),
				503
			);
			assert_eq!(
				client.get_object().bucket(h.bucket.to_string()).key(&key).send().await.unwrap_err().code(),
				Some("ServiceUnavailable")
			);
			assert_eq!(
				client
					.put_object()
					.bucket(h.bucket.to_string())
					.key(&key)
					.body(b"must-not-dispatch".to_vec().into())
					.send()
					.await
					.unwrap_err()
					.code(),
				Some("ServiceUnavailable")
			);
			assert_eq!(
				client.delete_object().bucket(h.bucket.to_string()).key(&key).send().await.unwrap_err().code(),
				Some("ServiceUnavailable")
			);
			let port = h.manifest["ports"]["hydra"][owner]["operations"].as_u64().unwrap() as u16;
			assert_eq!(status(port, "/livez").await, 200);
			assert_eq!(status(port, "/readyz").await, 503);
		}
		let safe = h.f.call("GET", "/settings", Value::Null, &admin, None, None).await;
		assert_eq!(safe.status, 200);
		let reveal =
			h.f.call(
				"POST",
				&format!("{credential_path}/reveal"),
				json!({"reason":"must remain blocked after actual WAL loss"}),
				&admin,
				current.body["revision"].as_str(),
				None,
			)
			.await;
		assert_eq!(reveal.status, 503);
		assert!(!reveal.raw.contains("secretAccessKey"));
		for (route, bucket) in [("A", "local-a"), ("B", "local-b")] {
			let stats = control_json("stats", json!({"route":route})).await;
			assert_eq!(stats["watchedPaths"][format!("/{bucket}/{key}")]["GET"].as_u64().unwrap_or(0), 0);
			assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
		}
		evidence(
			&["T10-PG-05:actual-lost-ack-tail"],
			json!({"initial":initial,"promotion":promoted,"ackIds":ledger.iter().map(|a|a.operation_id).collect::<Vec<_>>(),"lostAckIds":lost,"rpoObjects":lost.len(),"gate":gate,"timeToRecoveryRequiredMs":start.elapsed().as_millis(),"servingRtoMs":null,"automaticRecovery":false}),
		);
	} else {
		let mut rto = None;
		for record in &ledger {
			wait_object(&h, &record.key, &record.expected_bytes).await;
			rto.get_or_insert(start.elapsed().as_millis());
			let exists: bool =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT EXISTS(SELECT 1 FROM operation WHERE id=$1 AND result_revision_id IS NOT NULL)",
						&[&record.operation_id],
					)
					.await
					.unwrap()
					.get(0);
			assert!(exists);
		}
		for owner in 0..2 {
			assert_eq!(
				status(h.manifest["ports"]["hydra"][owner]["operations"].as_u64().unwrap() as u16, "/readyz").await,
				200
			);
		}
		evidence(
			&["T10-PG-04:async-caught-up"],
			json!({"promotion":promoted,"ackIds":ledger.iter().map(|a|a.operation_id).collect::<Vec<_>>(),"lostAckCount":0,"rtoMs":rto.unwrap(),"condition":"quiesced writer and confirmed replay horizon"}),
		);
	}
	for record in &ledger {
		for (_, native) in &h.sources {
			native
				.client
				.delete_object()
				.bucket(&native.descriptor.bucket)
				.key(&record.key)
				.send()
				.await
				.unwrap();
		}
	}
	h.f.stop().await;
}
