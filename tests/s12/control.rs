use super::support::Database;
use s3_hydra::replication::{self as p, primary};
use uuid::Uuid;

#[tokio::test]
async fn p12_durable_clock_seed_survives_restart_and_ahead_peer_time() {
	let db = Database::fresh(true).await;
	let id = Uuid::new_v4();
	let (mut payload, mut clock) = db.payload(id);
	clock.utc_ms = time::OffsetDateTime::now_utc().unix_timestamp() * 1000 + 3_600_000;
	clock.logical_counter = 7;
	if let Some(p::event_payload::Record::CapabilityRequirement(value)) = &mut payload.record {
		value.first_seen_clock = Some(clock.clone());
	}
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	p::journal::append(&tx, db.context, id, id, "capability_requirement", &payload, &clock, None)
		.await
		.unwrap();
	tx.commit().await.unwrap();
	let tx = c.transaction().await.unwrap();
	p::journal::context(&tx).await.unwrap();
	let after = p::clock::next(db.context.site, Uuid::new_v4(), None).unwrap();
	assert!((after.utc_ms, after.logical_counter) > (clock.utc_ms, clock.logical_counter));
	assert!(
		after.utc_ms >= time::OffsetDateTime::now_utc().unix_timestamp() * 1000,
		"clock skew does not move the system clock or block local work"
	);
}

#[tokio::test]
async fn p12_primary_uses_latest_command_and_survives_bootstrap() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let change = |target: Uuid, time, action: Uuid| p::PrimaryChange {
		action_id: action.as_bytes().to_vec(),
		primary_site_id: target.as_bytes().to_vec(),
		clock: Some(p::Clock {
			utc_ms: time,
			logical_counter: 0,
			site_id: db.secondary.as_bytes().to_vec(),
			action_id: action.as_bytes().to_vec(),
		}),
	};
	let latest = change(db.secondary, 20, Uuid::new_v4());
	primary::apply(&tx, &latest).await.unwrap();
	primary::apply(&tx, &change(db.context.primary, 10, Uuid::new_v4())).await.unwrap();
	assert_eq!(primary::current(&*tx, db.context.primary).await.unwrap(), db.secondary);
	primary::apply(&tx, &latest).await.unwrap();
	let mut equivocation = latest;
	equivocation.primary_site_id = db.context.primary.as_bytes().to_vec();
	assert!(primary::apply(&tx, &equivocation).await.is_err());
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_capture_emits_only_actual_fields_after_peer_apply() {
	use secrecy::ExposeSecret;
	let db = Database::fresh(true).await;
	let user = Uuid::new_v4();
	let hash = s3_hydra::password::Passwords
		.hash(secrecy::SecretString::from("P12-test-password-canary-71"))
		.await
		.unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,'p12-admin','Original','full_access','active')",
		&[&user],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
		&[&user, &hash.expose_secret()],
	)
	.await
	.unwrap();
	p::config::capture(&tx, &db.keyring, "users", user, Uuid::new_v4()).await.unwrap();
	let before: i64 = tx.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get(0);
	// Model a remotely selected projection and refresh the same capture baseline used by apply.
	tx.execute("UPDATE ui_user SET display_name='Peer name' WHERE id=$1", &[&user]).await.unwrap();
	p::control::baseline(&tx, "users", user).await.unwrap();
	tx.execute("UPDATE ui_user SET normalized_login='p12-renamed' WHERE id=$1", &[&user])
		.await
		.unwrap();
	p::config::capture(&tx, &db.keyring, "users", user, Uuid::new_v4()).await.unwrap();
	let after: i64 = tx.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get(0);
	assert_eq!(after - before, 1, "a local rename must not recapture peer fields or password");
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_equal_foreign_auth_counter_still_invalidates_sessions() {
	use secrecy::ExposeSecret;
	let db = Database::fresh(true).await;
	let user = Uuid::new_v4();
	let hash = s3_hydra::password::Passwords
		.hash(secrecy::SecretString::from("P12-generation-password-canary-72"))
		.await
		.unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,'p12-generation','Generation','full_access','active')",
		&[&user],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
		&[&user, &hash.expose_secret()],
	)
	.await
	.unwrap();
	// Initial canonical public state, with the same numeric generation on both sites.
	p::config::capture(&tx, &db.keyring, "users", user, Uuid::new_v4()).await.unwrap();
	let before: i64 = tx
		.query_one("SELECT auth_generation::bigint FROM ui_user WHERE id=$1", &[&user])
		.await
		.unwrap()
		.get(0);
	tx.execute(
		"UPDATE config_register SET value='\"read_only\"'::jsonb WHERE entity_type='users' AND entity_id=$1 AND field_path='role'",
		&[&user],
	)
	.await
	.unwrap();
	p::config_project::project(&tx, db.context, &db.keyring, "users", user, true).await.unwrap();
	let after: i64 = tx
		.query_one("SELECT auth_generation::bigint FROM ui_user WHERE id=$1", &[&user])
		.await
		.unwrap()
		.get(0);
	assert!(after > before, "foreign counter equality must not retain an old authorized session");
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_last_admin_conflict_preserves_primary_action() {
	use secrecy::ExposeSecret;
	let db = Database::fresh(true).await;
	let first = Uuid::new_v4();
	let second = Uuid::new_v4();
	let hash = s3_hydra::password::Passwords
		.hash(secrecy::SecretString::from("P12-admin-conflict-canary-73"))
		.await
		.unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	for (id, login) in [(first, "p12-first"), (second, "p12-second")] {
		tx.execute(
			"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,$2,$2,'full_access','active')",
			&[&id, &login],
		)
		.await
		.unwrap();
		tx.execute(
			"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
			&[&id, &hash.expose_secret()],
		)
		.await
		.unwrap();
		p::config::capture(&tx, &db.keyring, "users", id, Uuid::new_v4()).await.unwrap();
	}
	let peer_context = p::control::next(
		&tx,
		p::journal::Context {
			site: db.secondary,
			..db.context
		},
	)
	.await
	.unwrap();
	tx.execute("UPDATE ui_user SET state='blocked' WHERE id=$1", &[&first]).await.unwrap();
	p::config::capture(&tx, &db.keyring, "users", first, Uuid::new_v4()).await.unwrap();
	let action = Uuid::new_v4();
	let clock = p::clock::next(db.secondary, action, None).unwrap();
	let change = p::ConfigMutation {
		action_id: action.as_bytes().to_vec(),
		entity_type: "users".into(),
		entity_id: second.as_bytes().to_vec(),
		field_path: "state".into(),
		clock: Some(clock),
		value: Some(p::config_mutation::Value::ValidatedJson(b"\"blocked\"".to_vec())),
		action_group_count: 1,
		entity_generation: 1,
		control: Some(peer_context),
		..Default::default()
	};
	p::control::apply_group(&tx, db.context, &db.keyring, &[change]).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT state FROM ui_user WHERE id=$1", &[&first])
			.await
			.unwrap()
			.get::<_, String>(0),
		"blocked"
	);
	assert_eq!(
		tx.query_one("SELECT state FROM ui_user WHERE id=$1", &[&second])
			.await
			.unwrap()
			.get::<_, String>(0),
		"active"
	);
	assert_eq!(
		tx.query_one(
			"SELECT state FROM control_action WHERE producer_site=$1 AND action_id=$2",
			&[&db.secondary, &action]
		)
		.await
		.unwrap()
		.get::<_, String>(0),
		"blocked"
	);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_namespace_conflict_is_domain_blocked_without_peer_gate() {
	use secrecy::ExposeSecret;
	let db = Database::fresh(true).await;
	let first = Uuid::new_v4();
	let second = Uuid::new_v4();
	let hash = s3_hydra::password::Passwords
		.hash(secrecy::SecretString::from("P12-namespace-canary-74"))
		.await
		.unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	for (id, login) in [(first, "p12-name-first"), (second, "p12-name-second")] {
		tx.execute(
			"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,$2,$2,'full_access','active')",
			&[&id, &login],
		)
		.await
		.unwrap();
		tx.execute(
			"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
			&[&id, &hash.expose_secret()],
		)
		.await
		.unwrap();
		p::config::capture(&tx, &db.keyring, "users", id, Uuid::new_v4()).await.unwrap();
	}
	let peer = p::control::next(
		&tx,
		p::journal::Context {
			site: db.secondary,
			..db.context
		},
	)
	.await
	.unwrap();
	tx.execute("UPDATE ui_user SET normalized_login='p12-shared-name' WHERE id=$1", &[&first])
		.await
		.unwrap();
	p::config::capture(&tx, &db.keyring, "users", first, Uuid::new_v4()).await.unwrap();
	let action = Uuid::new_v4();
	let clock = p::clock::next(db.secondary, action, None).unwrap();
	let change = p::ConfigMutation {
		action_id: action.as_bytes().to_vec(),
		entity_type: "users".into(),
		entity_id: second.as_bytes().to_vec(),
		field_path: "normalized_login".into(),
		clock: Some(clock),
		value: Some(p::config_mutation::Value::ValidatedJson(b"\"p12-shared-name\"".to_vec())),
		action_group_count: 1,
		entity_generation: 1,
		control: Some(peer),
		..Default::default()
	};
	assert!(
		p::control::apply_group(&tx, db.context, &db.keyring, &[change]).await.is_ok(),
		"ordinary namespace contention must not quarantine the peer"
	);
	assert_eq!(
		tx.query_one("SELECT normalized_login FROM ui_user WHERE id=$1", &[&first])
			.await
			.unwrap()
			.get::<_, String>(0),
		"p12-shared-name"
	);
	assert_eq!(
		tx.query_one("SELECT normalized_login FROM ui_user WHERE id=$1", &[&second])
			.await
			.unwrap()
			.get::<_, String>(0),
		"p12-name-second"
	);
	assert_eq!(
		tx.query_one(
			"SELECT state FROM control_action WHERE producer_site=$1 AND action_id=$2",
			&[&db.secondary, &action]
		)
		.await
		.unwrap()
		.get::<_, String>(0),
		"blocked"
	);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_legacy_capture_baseline_creates_no_journal_backfill() {
	use secrecy::ExposeSecret;
	let db = Database::fresh(true).await;
	let id = Uuid::new_v4();
	let hash = s3_hydra::password::Passwords
		.hash(secrecy::SecretString::from("P12-legacy-baseline-canary-75"))
		.await
		.unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,'p12-legacy','Legacy','full_access','active')",
		&[&id],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO local_credential(user_id,password_hash) VALUES($1,$2)",
		&[&id, &hash.expose_secret()],
	)
	.await
	.unwrap();
	p::control::initialize_baseline(&tx, db.context, &db.keyring).await.unwrap();
	p::control::initialize_baseline(&tx, db.context, &db.keyring).await.unwrap();
	assert_eq!(tx.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get::<_, i64>(0), 0);
	tx.execute("UPDATE ui_user SET display_name='Renamed' WHERE id=$1", &[&id]).await.unwrap();
	p::config::capture(&tx, &db.keyring, "users", id, Uuid::new_v4()).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get::<_, i64>(0),
		1,
		"upgrade must not assert unchanged legacy fields as a new action"
	);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_unchanged_peer_cipher_is_not_recaptured_by_key_rename() {
	let db = Database::fresh(true).await;
	let key = Uuid::new_v4();
	let secret = Uuid::new_v4();
	let sc = s3_hydra::security::SecretContext {
		installation: db.context.installation,
		id: secret,
		owner: key,
		purpose: "own_key".into(),
	};
	let cipher = db.keyring.encrypt(&sc, &secrecy::SecretString::from("P12-secret-rename-canary-76")).unwrap();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext) VALUES($1,'own_key',$2,'credential_aead_v1',$3,$4,$5)",
		&[&secret, &key, &cipher.key_id, &cipher.nonce, &cipher.ciphertext],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind) VALUES($1,'P12-RENAME-FAKE',$2,'own')",
		&[&key, &secret],
	)
	.await
	.unwrap();
	p::control::baseline(&tx, "keys", key).await.unwrap();
	p::control::baseline(&tx, "secrets", secret).await.unwrap();
	tx.execute("UPDATE key_material SET label='Renamed' WHERE id=$1", &[&key]).await.unwrap();
	p::config::capture(&tx, &db.keyring, "keys", key, Uuid::new_v4()).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get::<_, i64>(0),
		1,
		"a key rename must not claim an unchanged peer cipher"
	);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_control_waits_for_referenced_primary_assignment() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let mut context = p::control::next(&tx, db.context).await.unwrap();
	context.primary_assignment_clock.as_mut().unwrap().action_id = Uuid::new_v4().as_bytes().to_vec();
	let value = p::ConfigMutation {
		entity_id: Uuid::new_v4().as_bytes().to_vec(),
		clock: Some(p::clock::next(db.context.site, Uuid::new_v4(), None).unwrap()),
		control: Some(context),
		..Default::default()
	};
	assert!(
		p::control::ready(&tx, &value).await.is_err(),
		"primary context is a dependency, not a caller assertion"
	);
}

#[tokio::test]
async fn p12_background_modes_do_not_drop_foreground_obligations() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let c = db.pool.get().await.unwrap();
	c.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-background')", &[&bucket])
		.await
		.unwrap();
	c.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	assert!(!c.query_one("SELECT hydra_background_allowed($1)", &[&bucket]).await.unwrap().get::<_, bool>(0));
	c.execute("UPDATE bucket_policy SET partition_background='local_primary' WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap();
	assert!(c.query_one("SELECT hydra_background_allowed($1)", &[&bucket]).await.unwrap().get::<_, bool>(0));
	c.execute("UPDATE peer_local_state SET primary_site_id=$1", &[&db.secondary]).await.unwrap();
	assert!(!c.query_one("SELECT hydra_background_allowed($1)", &[&bucket]).await.unwrap().get::<_, bool>(0));
}
