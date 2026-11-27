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
	state::{StateError, projection::Candidate},
};
use secrecy::{ExposeSecret, SecretString};
use uuid::Uuid;

#[tokio::test]
async fn p13_fresh_snapshot_waits_for_the_admin_group_without_accepting_an_adminless_snapshot() {
	for valid in [true, false] {
		let db = Database::fresh(true).await;
		let hash = s3_hydra::password::Passwords
			.hash(SecretString::from("P13-admin-projection-canary-19"))
			.await
			.unwrap();
		let mut c = db.pool.get().await.unwrap();
		let tx = c.transaction().await.unwrap();
		let mut users = Vec::new();
		for name in ["ordered-a", "ordered-b"] {
			let user = Uuid::new_v4();
			let action = Uuid::new_v4();
			tx.execute(
				"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,$2,$2,'full_access','active')",
				&[&user, &name],
			)
			.await
			.unwrap();
			tx.execute(
				"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
				&[&user, &hash.expose_secret()],
			)
			.await
			.unwrap();
			p::config::capture(&tx, &db.keyring, "users", user, action).await.unwrap();
			let first: Uuid = tx
				.query_one("SELECT event_id FROM outbox_event WHERE producer_id=$1 ORDER BY event_id LIMIT 1", &[&action])
				.await
				.unwrap()
				.get(0);
			users.push((first, user));
		}
		users.sort_by_key(|v| v.0);
		assert!(users[0].0 < users[1].0);
		// Select the earlier group to be read-only. No IDs, bytes or hashes are rewritten.
		for (_, user) in users.iter().take(if valid { 1 } else { 2 }) {
			tx.execute("UPDATE ui_user SET role='read_only' WHERE id=$1", &[user]).await.unwrap();
			p::config::capture(&tx, &db.keyring, "users", *user, Uuid::new_v4()).await.unwrap();
		}
		tx.commit().await.unwrap();
		drop(c);
		let manifest = snapshot::export(
			&db.pool,
			&ExportRequest {
				context: db.context,
				operation: Uuid::new_v4(),
				recipient: db.secondary,
				worker: Uuid::new_v4(),
				limits: Limits::default(),
			},
		)
		.await
		.unwrap();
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
		let result = merge::prepare(&peer.pool, peer.context, &db.keyring, &candidate, imported.id).await;
		if valid {
			result.expect("read-only group before admin must wait for its projection dependency");
			let c = candidate.pool(&peer.pool).get().await.unwrap();
			assert_eq!(
				c.query_one("SELECT count(*) FROM ui_user WHERE role='full_access' AND state='active' AND NOT deleted", &[])
					.await
					.unwrap()
					.get::<_, i64>(0),
				1
			);
			assert_eq!(
				c.query_one("SELECT role FROM ui_user WHERE id=$1", &[&users[0].1])
					.await
					.unwrap()
					.get::<_, String>(0),
				"read_only"
			);
		} else {
			assert!(
				matches!(result, Err(StateError::Peer("SNAPSHOT_PENDING_FACTS"))),
				"a snapshot without an admin must never bypass the invariant: {result:?}"
			);
			let c = peer.pool.get().await.unwrap();
			assert_eq!(c.projection_generation(), Some(1));
			assert_eq!(c.query_one("SELECT count(*) FROM ui_user", &[]).await.unwrap().get::<_, i64>(0), 0);
		}
	}
}
