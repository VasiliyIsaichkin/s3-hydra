use s3_hydra::{
	recovery::{
		merge, overlay,
		snapshot::{
			self, ExportRequest, Limits,
			import::{Import, ImportRequest},
		},
	},
	replication::{self as p, journal},
	state::projection::Candidate,
};
use uuid::Uuid;
#[tokio::test]
async fn p13_snapshot_merge_uses_semantics_and_preserves_a_later_local_revocation() {
	let (db, _, bucket, _, _) = super::cache::setup().await;
	let user = Uuid::new_v4();
	let other = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let hash = s3_hydra::password::Passwords
		.hash(secrecy::SecretString::from("P13-merge-password-canary-19"))
		.await
		.unwrap();
	for (id, name) in [(user, "p13-merge-user"), (other, "p13-other-admin")] {
		tx.execute(
			"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,$2,$2,'full_access','active')",
			&[&id, &name],
		)
		.await
		.unwrap();
		use secrecy::ExposeSecret;
		tx.execute(
			"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
			&[&id, &hash.expose_secret()],
		)
		.await
		.unwrap();
		p::config::capture(&tx, &db.keyring, "users", id, Uuid::new_v4()).await.unwrap();
	}
	let action = Uuid::new_v4();
	let (mut payload, clock) = db.payload(action);
	if let Some(p::event_payload::Record::CapabilityRequirement(v)) = payload.record.as_mut() {
		v.bucket_id = bucket.as_bytes().to_vec();
	}
	journal::append(&tx, db.context, action, action, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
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
	let import = Import::begin(
		&db.pool,
		&ImportRequest {
			context: journal::Context {
				site: db.secondary,
				..db.context
			},
			donor: db.context.site,
			operation: Uuid::new_v4(),
			worker: Uuid::new_v4(),
			limits: Limits::default(),
		},
		&manifest,
	)
	.await
	.unwrap();
	for n in 0..manifest.total_chunks {
		let chunk = snapshot::read_chunk(&db.pool, Uuid::from_slice(&manifest.snapshot_id).unwrap(), n)
			.await
			.unwrap()
			.unwrap();
		import.accept(&db.pool, &chunk).await.unwrap();
	}
	import.finish(&db.pool, &db.keyring).await.unwrap();
	let candidate = Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
	candidate.clone_local(&db.pool).await.unwrap();
	merge::prepare(&db.pool, db.context, &db.keyring, &candidate, import.id)
		.await
		.expect("typed shadow merge required");
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("UPDATE ui_user SET role='read_only',display_name='local-later' WHERE id=$1", &[&user])
		.await
		.unwrap();
	p::config::capture(&tx, &db.keyring, "users", user, Uuid::new_v4()).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	overlay::catch_up(&db.pool, db.context, &db.keyring, &candidate).await.unwrap();
	overlay::activate(&db.pool, db.context, &db.keyring, &candidate).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let r = c.query_one("SELECT role,display_name FROM ui_user WHERE id=$1", &[&user]).await.unwrap();
	assert_eq!(r.get::<_, String>(0), "read_only");
	assert_eq!(r.get::<_, String>(1), "local-later");
	assert_eq!(
		c.query_one("SELECT count(*) FROM required_capability WHERE bucket_id=$1 AND feature='range'", &[&bucket])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1,
		"snapshot must be projected, not just copied into private storage"
	);
	assert_eq!(c.projection_generation(), Some(2));
}
