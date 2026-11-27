use super::support::{Database, evidence};
use s3_hydra::{
	replication::{self as p, journal, receive},
	state::{self, StateError},
};
use std::time::Duration;
use uuid::Uuid;

async fn toxic(remove: bool) {
	let endpoint = std::env::var("HYDRA_STATE_TOXIPROXY").expect("owned PG transport required");
	let url = url::Url::parse(&endpoint).unwrap();
	let (method, path, body) = if remove {
		("DELETE", "/proxies/PG/toxics/p11-commit-reply", String::new())
	} else {
		(
			"POST",
			"/proxies/PG/toxics",
			serde_json::json!({"name":"p11-commit-reply","type":"timeout","stream":"downstream","toxicity":1,"attributes":{"timeout":100}}).to_string(),
		)
	};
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
async fn p11_commit_reply_loss_and_replay() {
	let db = Database::fresh(true).await;
	let id = Uuid::new_v4();
	let (payload, clock) = db.payload(id);
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	toxic(false).await;
	let result = tokio::time::timeout(Duration::from_secs(5), state::commit(tx)).await;
	toxic(true).await;
	drop(c);
	assert_eq!(result.unwrap().unwrap_err(), StateError::CommitUnknown);
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	assert_eq!(journal::publish(&db.pool, 100).await.unwrap(), vec![(id, 1)]);
	assert!(journal::publish(&db.pool, 100).await.unwrap().is_empty());
	evidence("T11-JOURNAL:commit-unknown");
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&db.context.site])
		.await
		.unwrap();
	drop(c);
	let Some(p::journal_result::Result::Batch(batch)) = journal::pull(&db.pool, epoch, 0, 100, 1048576).await.unwrap().result else {
		panic!()
	};
	let holder = db.owner.get().await.unwrap();
	holder.batch_execute("CREATE FUNCTION p11_receive_commit_barrier() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(4411992); RETURN NEW; END $$; CREATE CONSTRAINT TRIGGER p11_receive_commit_barrier AFTER INSERT ON inbox_event DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION p11_receive_commit_barrier()").await.unwrap();
	holder.query_one("SELECT pg_advisory_lock(4411992)", &[]).await.unwrap();
	let receiver = journal::Context {
		site: db.secondary,
		..db.context
	};
	let disruption = async {
		let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
		loop {
			let c = db.owner.get().await.unwrap();
			let blocked: bool = c
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND objid=4411992 AND NOT granted)",
					&[],
				)
				.await
				.unwrap()
				.get(0);
			drop(c);
			if blocked {
				break;
			}
			assert!(tokio::time::Instant::now() < deadline, "receive must enter COMMIT");
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		toxic(false).await;
		let _ = holder.query_one("SELECT pg_advisory_unlock(4411992)", &[]).await;
	};
	let (result, ()) = tokio::join!(
		tokio::time::timeout(
			Duration::from_secs(8),
			receive::accept(&db.pool, receiver, db.context.site, &batch, Duration::from_secs(86400))
		),
		disruption
	);
	toxic(true).await;
	drop(holder);
	assert_eq!(result.unwrap().unwrap_err(), StateError::CommitUnknown);
	db.owner
		.get()
		.await
		.unwrap()
		.batch_execute("DROP TRIGGER p11_receive_commit_barrier ON inbox_event; DROP FUNCTION p11_receive_commit_barrier()")
		.await
		.unwrap();
	let result = receive::accept(&db.pool, receiver, db.context.site, &batch, Duration::from_secs(86400))
		.await
		.unwrap();
	assert!(matches!(
		result.result,
		Some(p::batch_result::Result::Ack(p::BatchAck {
			durable_received_through: 1,
			applied_through: 0,
			..
		}))
	));
	assert_eq!(
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM inbox_event", &[])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1
	);
	evidence("T11-RECEIVE:receive-commit-unknown");
}
