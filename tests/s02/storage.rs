use super::support::*;
use s3_hydra::{
	runtime::config::CommandKind,
	state::{self, StateError, operations, outbox, types::*},
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[tokio::test]
async fn collision_with_existing_accelerator_never_merges_full_keys() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let first = request(b, "collision-one");
	let second = request(b, "collision-two");
	let a = operations::prepare(&p.foreground, &first, 60000).await.unwrap();
	p.foreground
		.get()
		.await
		.unwrap()
		.execute("UPDATE object_lease SET key_hash=$1 WHERE operation_id=$2", &[&second.key.hash(), &first.id])
		.await
		.unwrap();
	let z = operations::prepare(&p.foreground, &second, 60000).await.unwrap();
	assert_eq!(a.token, 1);
	assert_eq!(z.token, 1);
	assert_eq!(
		p.management
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM object_lease WHERE bucket_id=$1 AND key_hash=$2",
				&[&b, &second.key.hash()]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
		2
	);
	operations::commit_metadata(&p.foreground, &a, &decision()).await.unwrap();
	operations::commit_metadata(&p.foreground, &z, &decision()).await.unwrap();
}

#[tokio::test]
async fn a_fresh_repeat_upgrade_and_ledger_drift() {
	let pool = migration();
	let client = pool.get().await.unwrap();
	client.batch_execute("DROP SCHEMA IF EXISTS hydra CASCADE").await.unwrap();
	drop(client);
	let c = config(CommandKind::Migrate);
	state::migrations::migrate(&c).await.unwrap();
	state::migrations::migrate(&c).await.unwrap();
	let client = pool.get().await.unwrap();
	let count: i64 = client.query_one("SELECT count(*) FROM hydra.schema_migration", &[]).await.unwrap().get(0);
	assert_eq!(count, state::migrations::MIGRATIONS.len() as i64);
	client
		.execute("UPDATE hydra.schema_migration SET digest=$1 WHERE version=2", &[&vec![0u8; 32]])
		.await
		.unwrap();
	assert_eq!(state::migrations::migrate(&c).await.unwrap_err(), StateError::Migration);
	client.batch_execute("DROP SCHEMA hydra CASCADE; CREATE SCHEMA hydra; SET search_path=hydra,pg_catalog; CREATE TABLE schema_migration(version integer PRIMARY KEY,digest bytea NOT NULL,applied_at timestamptz NOT NULL DEFAULT now())").await.unwrap();
	for (i, sql) in state::migrations::MIGRATIONS.iter().take(2).enumerate() {
		client.batch_execute(sql).await.unwrap();
		client
			.execute(
				"INSERT INTO schema_migration(version,digest) VALUES($1,$2)",
				&[&((i + 1) as i32), &Sha256::digest(sql.as_bytes()).to_vec()],
			)
			.await
			.unwrap();
	}
	drop(client);
	state::migrations::migrate(&c).await.unwrap();
	pools().check().await.unwrap();
}

#[tokio::test]
async fn runtime_role_cannot_ddl_escalate_or_modify_ledger() {
	let client = pools().management.get().await.unwrap();
	for sql in [
		"CREATE TABLE hydra.forbidden(id int)",
		"CREATE TABLE public.forbidden(id int)",
		"CREATE TEMP TABLE forbidden(id int)",
		"SET ROLE hydra_migration",
		"UPDATE hydra.schema_migration SET version=999",
	] {
		let err = client.batch_execute(sql).await.unwrap_err();
		assert_eq!(err.code().unwrap().code(), "42501");
	}
	assert!(
		!client
			.query_one("SELECT pg_has_role(current_user,'hydra_migration','MEMBER')", &[])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
}

#[tokio::test]
async fn tls_rejects_wrong_ca_wrong_hostname_even_with_dsn_opt_out() {
	let mut c = config(CommandKind::Serve);
	c.config.database.ca_cert_path = Some(c.config.database.ca_cert_path.unwrap().with_file_name("wrong-ca.crt"));
	let p = state::database::Pools::new(&c.config.database, c.postgres_dsn.as_ref().unwrap()).unwrap();
	assert!(p.check().await.is_err());
	let c = config(CommandKind::Serve);
	use secrecy::ExposeSecret;
	let dsn = secrecy::SecretString::from(
		c.postgres_dsn
			.as_ref()
			.unwrap()
			.expose_secret()
			.replace("host=localhost", "host=127.0.0.1")
			.replace("sslmode=require", "sslmode=disable"),
	);
	let p = state::database::Pools::new(&c.config.database, &dsn).unwrap();
	assert!(p.check().await.is_err());
	let p = pools();
	let client = p.management.get().await.unwrap();
	assert!(
		client
			.query_one("SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()", &[])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	assert_eq!(p.foreground.status().max_size, 4);
	assert_eq!(p.background.status().max_size, 2);
	assert_eq!(p.management.status().max_size, 2);
}

#[tokio::test]
async fn exact_keys_collision_native_null_and_metadata_atomicity() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let mut ids = vec![];
	for key in ["a/b", "a//b", "A/b", "é", "e\u{301}", "null"] {
		let req = request(b, key);
		let lease = operations::prepare(&p.foreground, &req, 60000).await.unwrap();
		// Deliberate accelerator collision: full key remains the actual identity.
		p.foreground
			.get()
			.await
			.unwrap()
			.execute("UPDATE object_lease SET key_hash=$1 WHERE operation_id=$2", &[&vec![0u8; 32], &req.id])
			.await
			.unwrap();
		let d = decision();
		operations::commit_metadata(&p.foreground, &lease, &d).await.unwrap();
		assert_eq!(
			operations::lookup(&p.foreground, req.id, &req.request_digest).await.unwrap(),
			Some(DurableOutcome::MetadataCommitted(d.revision))
		);
		assert_eq!(operations::lookup(&p.foreground, req.id, &[0; 32]).await.unwrap_err(), StateError::Conflict);
		ids.push(d);
	}
	let client = p.management.get().await.unwrap();
	assert_eq!(
		client
			.query_one("SELECT count(*) FROM object_head WHERE bucket_id=$1", &[&b])
			.await
			.unwrap()
			.get::<_, i64>(0),
		6
	);
	assert_eq!(
		client
			.query_one(
				"SELECT count(*) FROM outbox_event WHERE event_id=ANY($1)",
				&[&ids.iter().map(|v| v.event_id).collect::<Vec<_>>()]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
		6
	);
	let s1 = source(&p.foreground).await;
	let s2 = source(&p.foreground).await;
	for (source, version) in [(s1, Some("null")), (s2, None)] {
		client
			.execute(
				"INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,state) VALUES($1,$2,$3,$4,'indeterminate')",
				&[&ids[0].revision, &source, &ids[0].logical_version, &version],
			)
			.await
			.unwrap();
	}
	let native_counts = client
		.query_one(
			"SELECT count(*) FILTER(WHERE native_version_id IS NULL),count(*) FILTER(WHERE native_version_id='null') FROM replica_state WHERE revision_id=$1",
			&[&ids[0].revision],
		)
		.await
		.unwrap();
	assert_eq!((native_counts.get::<_, i64>(0), native_counts.get::<_, i64>(1)), (1, 1));
	let row = client
		.query_one("SELECT count(*) FROM object_head WHERE bucket_id=$1 AND state='live'", &[&b])
		.await
		.unwrap();
	assert_eq!(row.get::<_, i64>(0), 0, "metadata receipt must not fake S3 success");
}

#[tokio::test]
async fn outbox_commit_reorder_prefix_duplicate_and_rollback() {
	let p = pools();
	let mut c1 = p.foreground.get().await.unwrap();
	let mut c2 = p.foreground.get().await.unwrap();
	let t1 = c1.transaction().await.unwrap();
	let t2 = c2.transaction().await.unwrap();
	let first = Uuid::new_v4();
	let second = Uuid::new_v4();
	let e1 = Event {
		id: first,
		producer: first,
		kind: "test",
		payload: b"first",
	};
	let e2 = Event {
		id: second,
		producer: second,
		kind: "test",
		payload: b"second",
	};
	outbox::insert(&t1, &e1).await.unwrap();
	outbox::insert(&t2, &e2).await.unwrap();
	t2.commit().await.unwrap();
	let before = outbox::publish(&p.background, 256).await.unwrap();
	assert!(before.iter().any(|(id, _)| *id == second));
	assert!(!before.iter().any(|(id, _)| *id == first));
	t1.commit().await.unwrap();
	let after = outbox::publish(&p.background, 256).await.unwrap();
	assert!(after.iter().any(|(id, _)| *id == first));
	let tx = c1.transaction().await.unwrap();
	outbox::insert(&tx, &e1).await.unwrap();
	tx.commit().await.unwrap();
	let tx = c1.transaction().await.unwrap();
	assert_eq!(
		outbox::insert(&tx, &Event { payload: b"changed", ..e1 }).await.unwrap_err(),
		StateError::Conflict
	);
	tx.rollback().await.unwrap();
	let tx = c1.transaction().await.unwrap();
	let rollback = Uuid::new_v4();
	outbox::insert(
		&tx,
		&Event {
			id: rollback,
			producer: rollback,
			kind: "test",
			payload: b"rollback",
		},
	)
	.await
	.unwrap();
	tx.rollback().await.unwrap();
	let row = c2.query_one("SELECT count(*),max(sequence)::bigint FROM published_event", &[]).await.unwrap();
	assert_eq!(row.get::<_, i64>(0), row.get::<_, i64>(1));
	assert!(!outbox::publish(&p.background, 256).await.unwrap().iter().any(|(id, _)| *id == rollback));
}
