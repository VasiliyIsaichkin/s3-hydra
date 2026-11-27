use super::{pair::Peer, support::Database};
use s3_hydra::{
	recovery::{
		merge,
		snapshot::{
			self, ExportRequest, Limits,
			import::{Import, ImportRequest},
		},
	},
	replication as p,
	state::projection::Candidate,
};
use uuid::Uuid;

#[tokio::test]
async fn p13_fresh_snapshot_keeps_a_blocked_control_without_selecting_or_reapplying_it() {
	let db = Database::fresh(true).await;
	let user = Uuid::new_v4();
	let action = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,'blocked-create','blocked-create','full_access','active')",
		&[&user],
	)
	.await
	.unwrap();
	p::config::capture(&tx, &db.keyring, "users", user, action).await.unwrap();
	tx.execute(
		"UPDATE control_action SET state='blocked',reason='NAMESPACE_COLLISION' WHERE producer_site=$1 AND action_id=$2",
		&[&db.context.site, &action],
	)
	.await
	.unwrap();
	tx.execute("DELETE FROM ui_user WHERE id=$1", &[&user]).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	let request = ExportRequest {
		context: db.context,
		operation: Uuid::new_v4(),
		recipient: db.secondary,
		worker: Uuid::new_v4(),
		limits: Limits::default(),
	};
	let manifest = snapshot::export(&db.pool, &request).await.unwrap();
	let peer = Peer::fresh(&db).await;
	let imported = Import::begin(
		&peer.pool,
		&ImportRequest {
			context: peer.context,
			donor: db.context.site,
			operation: Uuid::new_v4(),
			worker: Uuid::new_v4(),
			limits: Limits::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	for number in 0..manifest.total_chunks {
		let chunk = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), number)
			.await
			.unwrap()
			.unwrap();
		imported.accept(&peer.pool, &chunk).await.unwrap();
	}
	imported.finish(&peer.pool, &db.keyring).await.unwrap();
	let candidate = Candidate::begin(&peer.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&peer.pool).await.unwrap();
	merge::prepare(&peer.pool, peer.context, &db.keyring, &candidate, imported.id)
		.await
		.expect("blocked-only history is evidence, not a winner candidate");
	let c = candidate.pool(&peer.pool).get().await.unwrap();
	assert_eq!(
		c.query_one(
			"SELECT state FROM control_action WHERE producer_site=$1 AND action_id=$2",
			&[&db.context.site, &action]
		)
		.await
		.unwrap()
		.get::<_, String>(0),
		"blocked"
	);
	assert!(
		c.query_one(
			"SELECT count(*)>0 FROM control_proposal WHERE producer_site=$1 AND action_id=$2",
			&[&db.context.site, &action]
		)
		.await
		.unwrap()
		.get::<_, bool>(0)
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM ui_user WHERE id=$1", &[&user])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0,
		"blocked create must not grant access"
	);
	assert_eq!(
		c.query_one(
			"SELECT count(*) FROM hydra.snapshot_projection_record WHERE generation=$1 AND snapshot_id=$2 AND state<>'applied'",
			&[&candidate.generation, &imported.id]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		0
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get::<_, i64>(0),
		0,
		"history replay must not echo"
	);
}
