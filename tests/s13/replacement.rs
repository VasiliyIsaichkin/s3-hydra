use super::{api, support::Database};
use s3_hydra::{
	management::Management,
	runtime::config::{CommandKind, Config},
};
use serde_json::json;
use std::net::SocketAddr;
use uuid::Uuid;
struct Stop(tokio::task::AbortHandle);
impl Drop for Stop {
	fn drop(&mut self) {
		self.0.abort();
	}
}
#[tokio::test]
async fn p13_replacement_checkpoint_releases_only_the_proven_retired_delivery_range() {
	use s3_hydra::recovery::{compaction, operations, snapshot, worker::Worker};
	let db = Database::fresh(true).await;
	let epoch = super::compaction::seed_old(&db, 2).await;
	let new_site = Uuid::new_v4();
	let operation = Uuid::new_v4();
	let c = db.pool.get().await.unwrap();
	c.execute("INSERT INTO site(id,name) VALUES($1,'replacement-proof')", &[&new_site])
		.await
		.unwrap();
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'manual_rejoin_required')", &[&new_site])
		.await
		.unwrap();
	c.execute("UPDATE site SET deleted=true WHERE id=$1", &[&db.secondary]).await.unwrap();
	drop(c);
	operations::enqueue(
		&db.pool,
		&operations::Enqueue {
			id: operation,
			local: db.context.site,
			remote: Some(new_site),
			kind: "replacement".into(),
			expected_generation: 1,
			decision_generation: 1,
			body: json!({}),
		},
	)
	.await
	.unwrap();
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"INSERT INTO hydra.site_replacement(retired_site,replacement_site,operation_id,donor_site,donor_epoch,required_through) VALUES($1,$2,$3,$4,$5,2)",
			&[&db.secondary, &new_site, &operation, &db.context.site, &epoch],
		)
		.await
		.unwrap();
	let export_operation = Uuid::new_v4();
	let export = snapshot::export(
		&db.pool,
		&snapshot::ExportRequest {
			context: db.context,
			operation: export_operation,
			recipient: new_site,
			worker: Uuid::new_v4(),
			limits: Default::default(),
		},
	)
	.await
	.unwrap();
	let snapshot_id = Uuid::from_slice(&export.snapshot_id).unwrap();
	let grant = snapshot::grant::issue(&db.pool, db.context, snapshot_id, export_operation, new_site, 1)
		.await
		.unwrap();
	assert_eq!(
		compaction::run(&db.pool, db.context, 100).await.unwrap().deleted_outbox,
		0,
		"retirement and snapshot alone do not forgive delivery"
	);
	let config = Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap())
		.unwrap()
		.validate(CommandKind::Serve)
		.unwrap();
	let worker = Worker {
		management: Management::new(&config, db.pool.clone()).await.unwrap(),
		objects: None,
		peer: None,
		memory: std::sync::Arc::new(tokio::sync::Semaphore::new(32 * 1024 * 1024)),
		instance: Uuid::new_v4(),
	};
	worker.pending().await.unwrap();
	assert_eq!(compaction::run(&db.pool, db.context, 100).await.unwrap().deleted_outbox, 0);
	let request = s3_hydra::replication::RecoveryControlRequest {
		installation_id: db.context.installation.as_bytes().to_vec(),
		sender_site_id: new_site.as_bytes().to_vec(),
		recovery_operation_id: export_operation.as_bytes().to_vec(),
		grant_id: grant.as_bytes().to_vec(),
		snapshot_id: export.snapshot_id,
		manifest_sha256: export.manifest_sha256,
		decision_generation: 1,
		recipient_generation: 2,
		recipient_journal_epoch: Uuid::new_v4().as_bytes().to_vec(),
		s3_reconciled: true,
		complete: true,
		..Default::default()
	};
	assert!(snapshot::grant::checkpoint(&db.pool, db.context, new_site, &request).await.unwrap().completed);
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE hydra.recovery_operation SET next_attempt_at=clock_timestamp() WHERE id=$1",
			&[&operation],
		)
		.await
		.unwrap();
	worker.pending().await.unwrap();
	let c = db.pool.get().await.unwrap();
	assert!(
		c.query_one("SELECT verified_at IS NOT NULL FROM hydra.site_replacement", &[])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	assert_eq!(
		c.query_one("SELECT remote_applied_seq FROM peer_state WHERE remote_site_id=$1", &[&db.secondary])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"old raw ACK is never fabricated"
	);
	c.execute("UPDATE hydra.site_replacement SET donor_epoch=$1", &[&Uuid::new_v4()]).await.unwrap();
	drop(c);
	assert_eq!(
		compaction::run(&db.pool, db.context, 100).await.unwrap().deleted_outbox,
		0,
		"checkpoint of another epoch cannot release old delivery"
	);
	db.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE hydra.site_replacement SET donor_epoch=$1", &[&epoch])
		.await
		.unwrap();
	assert_eq!(
		compaction::run(&db.pool, db.context, 100).await.unwrap().deleted_outbox,
		2,
		"completed S3-reconciled replacement proves this exact range"
	);
}
#[tokio::test]
async fn p13_site_replacement_retires_only_the_named_identity_and_never_promotes_primary_implicitly() {
	let db = Database::fresh(true).await;
	let cfg = Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap())
		.unwrap()
		.validate(CommandKind::Serve)
		.unwrap();
	let state = Management::new(&cfg, db.pool.clone()).await.unwrap();
	let admin = api::session(&db, true).await;
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let router = s3_hydra::management::router(state.clone());
	let task = tokio::spawn(async move {
		axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap();
	});
	let _stop = Stop(task.abort_handle());
	let replacement = Uuid::new_v4();
	let path = format!("/sites/{}", db.secondary);
	let (_, old) = api::call((address, &state), "GET", &path, json!({}), &admin, None, Uuid::new_v4()).await;
	let body = json!({"replacementSiteId":replacement,"name":"replacement-c","peerEndpoint":"https://localhost:31999","externalFenceConfirmed":true,"reason":"owned discarded peer database"});
	let (status, result) = api::call(
		(address, &state),
		"POST",
		&format!("{path}/replacement"),
		body.clone(),
		&admin,
		old["revision"].as_str(),
		Uuid::new_v4(),
	)
	.await;
	assert_eq!(status, 202, "{result}");
	let c = db.pool.get().await.unwrap();
	assert!(
		c.query_one("SELECT deleted FROM site WHERE id=$1", &[&db.secondary])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	assert!(
		!c.query_one("SELECT deleted FROM site WHERE id=$1", &[&replacement])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	assert_eq!(
		c.query_one("SELECT site_id FROM primary_assignment", &[]).await.unwrap().get::<_, Uuid>(0),
		db.context.site
	);
	assert_eq!(
		c.query_one("SELECT remote_applied_seq FROM peer_state WHERE remote_site_id=$1", &[&db.secondary])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"retirement alone never forgives outstanding delivery"
	);
	drop(c);
	let path = format!("/sites/{}", db.context.site);
	let (_, primary) = api::call((address, &state), "GET", &path, json!({}), &admin, None, Uuid::new_v4()).await;
	assert_eq!(
		api::call(
			(address, &state),
			"POST",
			&format!("{path}/replacement"),
			body,
			&admin,
			primary["revision"].as_str(),
			Uuid::new_v4()
		)
		.await
		.0,
		409
	);
}
