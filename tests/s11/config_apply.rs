use super::support::{Database, evidence};
use s3_hydra::replication::{self as p, apply, config, journal, receive};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn p11_bootstrap_cipher_permissions_and_monotone_reads() {
	let db = Database::fresh(true).await;
	let id = Uuid::new_v4();
	let password = secrecy::SecretString::from("P11-only-unit-password-91");
	let hash = s3_hydra::password::Passwords.hash(password).await.unwrap();
	use secrecy::ExposeSecret;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO ui_user(id,normalized_login,display_name,role,state) VALUES($1,'p11-admin','P11','full_access','active')",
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
	config::capture(&tx, &db.keyring, "users", id, Uuid::new_v4()).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	let Some(p::journal_result::Result::Batch(batch)) = journal::pull(&db.pool, epoch, 0, 100, 1048576).await.unwrap().result else {
		panic!()
	};
	assert!(batch.events.len() > 2);
	for bytes in &batch.events {
		assert!(!bytes.windows(hash.expose_secret().len()).any(|w| w == hash.expose_secret().as_bytes()));
	}
	c.execute("DELETE FROM local_credential WHERE user_id=$1", &[&id]).await.unwrap();
	c.execute("DELETE FROM ui_user WHERE id=$1", &[&id]).await.unwrap();
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&db.context.site])
		.await
		.unwrap();
	drop(c);
	let receiver = journal::Context {
		site: db.secondary,
		..db.context
	};
	receive::accept(
		&db.pool,
		receiver,
		db.context.site,
		&p::EventBatch {
			events: batch.events[..1].to_vec(),
		},
		Duration::from_secs(86400),
	)
	.await
	.unwrap();
	assert_eq!(apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap(), 0);
	let c = db.pool.get().await.unwrap();
	assert_eq!(c.query_one("SELECT count(*) FROM ui_user", &[]).await.unwrap().get::<_, i64>(0), 0);
	drop(c);
	evidence("T11-APPLY:split-group");
	receive::accept(
		&db.pool,
		receiver,
		db.context.site,
		&p::EventBatch {
			events: batch.events[1..].to_vec(),
		},
		Duration::from_secs(86400),
	)
	.await
	.unwrap();
	let missing = Uuid::new_v4();
	let missing_ring=s3_hydra::security::KeyRing::parse(&secrecy::SecretString::from(serde_json::json!({"version":1,"activeKeyId":missing,"keys":{missing.to_string():base64::Engine::encode(&base64::engine::general_purpose::STANDARD,[19u8;32])}}).to_string())).unwrap();
	assert_eq!(apply::pending_batch(&db.pool, receiver, &missing_ring).await.unwrap(), 0);
	let c = db.pool.get().await.unwrap();
	assert_eq!(c.query_one("SELECT count(*) FROM ui_user", &[]).await.unwrap().get::<_, i64>(0), 0);
	assert!(
		c.query_one("SELECT EXISTS(SELECT 1 FROM inbox_event WHERE pending_reason='MISSING_MASTER_KEY')", &[])
			.await
			.unwrap()
			.get::<_, bool>(0)
	);
	c.execute("UPDATE inbox_event SET lease_until=NULL", &[]).await.unwrap();
	drop(c);
	evidence("T11-AUTH:missing-key");
	use prost::Message;
	let cipher = batch
		.events
		.iter()
		.find_map(|raw| {
			let envelope = p::JournalEvent::decode(raw.as_slice()).unwrap();
			let payload = p::EventPayload::decode(envelope.payload_bytes.as_slice()).unwrap();
			match payload.record {
				Some(p::event_payload::Record::ConfigMutation(p::ConfigMutation {
					value: Some(p::config_mutation::Value::SensitiveValue(v)),
					..
				})) => Some(v),
				_ => None,
			}
		})
		.unwrap();
	assert!(config::open(&db.keyring, Uuid::new_v4(), &cipher).is_err());
	let mut broken = cipher;
	broken.ciphertext_and_tag[0] ^= 1;
	assert!(config::open(&db.keyring, db.context.installation, &broken).is_err());
	evidence("T11-AUTH:wrong-aad");
	assert_eq!(apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap(), batch.events.len());
	let c = db.pool.get().await.unwrap();
	let row = c
		.query_one(
			"SELECT u.id,u.role,l.password_hash FROM ui_user u JOIN local_credential l ON l.user_id=u.id",
			&[],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, Uuid>(0), id);
	assert_eq!(row.get::<_, String>(1), "full_access");
	assert!(row.get::<_, String>(2) == hash.expose_secret(), "replicated credential differs");
	assert_eq!(
		c.query_one("SELECT applied_seq::bigint FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
			.await
			.unwrap()
			.get::<_, i64>(0),
		batch.events.len() as i64
	);
	assert_eq!(
		c.query_one("SELECT count(*) FROM outbox_event", &[]).await.unwrap().get::<_, i64>(0),
		batch.events.len() as i64
	);
	evidence("T11-AUTH:shared-user");
	evidence("T11-AUTH:encrypted-password");
	evidence("T11-APPLY:no-echo");
}
