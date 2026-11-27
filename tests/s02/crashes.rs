use super::support::*;
use s3_hydra::state::{self, operations, outbox, types::*};
use std::{io::Write, time::Duration};
use tokio::io::{AsyncBufReadExt, BufReader};
use uuid::Uuid;

#[tokio::test]
#[ignore = "subprocess helper; invoked by hard_crash_at_durable_boundaries"]
async fn crash_worker() {
	let phase = std::env::var("HYDRA_CRASH_PHASE").unwrap();
	let p = pools();
	let b = Uuid::parse_str(&std::env::var("HYDRA_CRASH_BUCKET").unwrap()).unwrap();
	let mut req = request(b, "crash");
	req.id = Uuid::parse_str(&std::env::var("HYDRA_CRASH_OPERATION").unwrap()).unwrap();
	let lease = operations::prepare(&p.foreground, &req, 60000).await.unwrap();
	let mut d = decision();
	d.event_id = Uuid::parse_str(&std::env::var("HYDRA_CRASH_EVENT").unwrap()).unwrap();
	let mut client = p.foreground.get().await.unwrap();
	let pending = if phase == "before-commit" {
		let tx = client.transaction().await.unwrap();
		outbox::insert(
			&tx,
			&Event {
				id: d.event_id,
				producer: req.id,
				kind: "test",
				payload: b"uncommitted",
			},
		)
		.await
		.unwrap();
		Some(tx)
	} else {
		if phase == "after-commit" || phase == "after-publication" {
			operations::commit_metadata(&p.foreground, &lease, &d).await.unwrap();
		}
		if phase == "after-publication" {
			outbox::publish(&p.background, 256).await.unwrap();
		}
		None
	};
	println!("CRASH_BARRIER");
	std::io::stdout().flush().unwrap();
	std::future::pending::<()>().await;
	drop(pending);
}

#[tokio::test]
async fn hard_crash_at_durable_boundaries() {
	for phase in ["after-prepare", "before-commit", "after-commit", "after-publication"] {
		let p = pools();
		let b = bucket(&p.foreground).await;
		let op = Uuid::new_v4();
		let event = Uuid::new_v4();
		let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
			.args(["--exact", "crashes::crash_worker", "--ignored", "--nocapture"])
			.env("HYDRA_CRASH_PHASE", phase)
			.env("HYDRA_CRASH_BUCKET", b.to_string())
			.env("HYDRA_CRASH_OPERATION", op.to_string())
			.env("HYDRA_CRASH_EVENT", event.to_string())
			.stdout(std::process::Stdio::piped())
			.stderr(std::process::Stdio::piped())
			.kill_on_drop(true)
			.spawn()
			.unwrap();
		let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
		tokio::time::timeout(Duration::from_secs(10), async {
			loop {
				let line = lines.next_line().await.unwrap().expect("worker exited before barrier");
				if line.contains("CRASH_BARRIER") {
					break;
				}
			}
		})
		.await
		.unwrap();
		child.kill().await.unwrap();
		let status = child.wait().await.unwrap();
		assert!(!status.success());
		drop(p);
		let fresh = pools();
		let result = operations::lookup(&fresh.foreground, op, &[42; 32]).await.unwrap().unwrap();
		let committed = matches!(phase, "after-commit" | "after-publication");
		assert_eq!(matches!(result, DurableOutcome::MetadataCommitted(_)), committed);
		let c = fresh.management.get().await.unwrap();
		assert_eq!(
			c.query_one("SELECT count(*) FROM outbox_event WHERE event_id=$1", &[&event])
				.await
				.unwrap()
				.get::<_, i64>(0),
			i64::from(committed)
		);
		assert_eq!(
			c.query_one("SELECT count(*) FROM published_event WHERE event_id=$1", &[&event])
				.await
				.unwrap()
				.get::<_, i64>(0),
			i64::from(phase == "after-publication")
		);
	}
}

async fn toxic(method: &str, path: &str, body: &str) {
	let base = std::env::var("HYDRA_STATE_TOXIPROXY").unwrap();
	let url = url::Url::parse(&base).unwrap();
	use tokio::io::{AsyncReadExt, AsyncWriteExt};
	let mut stream = tokio::net::TcpStream::connect((url.host_str().unwrap(), url.port().unwrap())).await.unwrap();
	stream
		.write_all(
			format!(
				"{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
				body.len()
			)
			.as_bytes(),
		)
		.await
		.unwrap();
	let mut response = String::new();
	stream.read_to_string(&mut response).await.unwrap();
	assert!(response.starts_with("HTTP/1.1 2"));
}

#[tokio::test]
async fn lost_pg_commit_reply_is_unknown_then_resolved_by_immutable_id() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let req = request(b, "ambiguous");
	let _lease = operations::prepare(&p.foreground, &req, 60000).await.unwrap();
	let mut client = p.foreground.get().await.unwrap();
	let tx = client.transaction().await.unwrap();
	tx.execute("UPDATE operation SET state='indeterminate' WHERE id=$1", &[&req.id]).await.unwrap();
	let id = Uuid::new_v4();
	outbox::insert(
		&tx,
		&Event {
			id,
			producer: req.id,
			kind: "uncertain",
			payload: b"metadata",
		},
	)
	.await
	.unwrap();
	// All writes acknowledged; suppress only subsequent downstream COMMIT reply.
	toxic(
		"POST",
		"/proxies/PG/toxics",
		r#"{"name":"commit-reply-loss","type":"timeout","stream":"downstream","toxicity":1,"attributes":{"timeout":100}}"#,
	)
	.await;
	let outcome = tokio::time::timeout(Duration::from_secs(5), state::commit(tx)).await;
	toxic("DELETE", "/proxies/PG/toxics/commit-reply-loss", "").await;
	assert_eq!(outcome.unwrap().unwrap_err(), state::StateError::CommitUnknown);
	let fresh = pools();
	assert_eq!(
		operations::lookup(&fresh.foreground, req.id, &req.request_digest).await.unwrap(),
		Some(DurableOutcome::Indeterminate)
	);
	assert!(
		operations::lookup(&fresh.foreground, Uuid::new_v4(), &req.request_digest)
			.await
			.unwrap()
			.is_none()
	);
	assert_eq!(
		fresh
			.management
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM outbox_event WHERE event_id=$1", &[&id])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
}
