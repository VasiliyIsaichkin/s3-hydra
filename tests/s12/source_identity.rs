use super::support::Database;
use s3_hydra::replication::{self as p, source_identity};
use uuid::Uuid;

#[tokio::test]
async fn p12_native_identity_and_generations_survive_foreign_counter_collision() {
	let db = Database::fresh(true).await;
	let source = Uuid::new_v4();
	let profile = Uuid::new_v4();
	let key = Uuid::new_v4();
	let secret = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext) VALUES($1,'provider_key',$2,'credential_aead_v1',$3,$4,$5)",
		&[&secret, &key, &Uuid::new_v4(), &vec![1u8; 12], &vec![1u8; 16]],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind,generation) VALUES($1,'P12-IDENTITY-FAKE',$2,'provider',1)",
		&[&key, &secret],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO backend_credential(profile_id,key_material_id,label,generation) VALUES($1,$2,'P12 identity',1)",
		&[&profile, &key],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,config_generation) VALUES($1,'https://localhost:19000','https://localhost:19000','fixture','r1','path',$2,1)",&[&source,&profile]).await.unwrap();
	let old = source_identity::state(&tx, source).await.unwrap();
	tx.execute("UPDATE encrypted_secret SET ciphertext=$2 WHERE id=$1", &[&secret, &vec![2u8; 16]])
		.await
		.unwrap();
	tx.execute("UPDATE backend_credential SET generation=1 WHERE profile_id=$1", &[&profile])
		.await
		.unwrap();
	tx.execute("UPDATE source_connection SET region='r2',config_generation=1 WHERE id=$1", &[&source])
		.await
		.unwrap();
	let current = source_identity::state(&tx, source).await.unwrap();
	assert!(current.config_generation > old.config_generation && current.credential_generation > old.credential_generation);
	assert_ne!(current.config_identity, old.config_identity);
	assert_ne!(current.credential_identity, old.credential_identity);
	let event = Uuid::new_v4();
	let clock = p::clock::next(db.secondary, event, None).unwrap();
	let value = p::CapabilityEvidence {
		source_id: source.as_bytes().to_vec(),
		fact_revision: 1,
		config_generation: 1,
		credential_generation: 1,
		feature: "basic".into(),
		operation: "PutGetHead".into(),
		state: "supported".into(),
		evidence_level: "functional_positive".into(),
		limits_json: b"{}".to_vec(),
		config_identity: current.config_identity.clone(),
		credential_identity: current.credential_identity.clone(),
		clock: Some(clock),
		..Default::default()
	};
	p::projections::apply(
		&tx,
		db.context,
		&p::EventPayload {
			record: Some(p::event_payload::Record::CapabilityEvidence(value)),
		},
		1,
		Uuid::new_v4(),
	)
	.await
	.unwrap();
	let row = tx
		.query_one(
			"SELECT config_generation::bigint,credential_generation::bigint FROM capability_evidence WHERE source_id=$1",
			&[&source],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, i64>(0), current.config_generation);
	assert_eq!(row.get::<_, i64>(1), current.credential_generation);
	for reverse in [false, true] {
		let feature = format!("counter_agnostic_{reverse}");
		let mut values = Vec::new();
		for (producer, generation, utc, state) in [(db.context.site, 1, 20, "forbidden"), (db.secondary, 7, 10, "supported")] {
			values.push(p::EventPayload {
				record: Some(p::event_payload::Record::CapabilityEvidence(p::CapabilityEvidence {
					source_id: source.as_bytes().to_vec(),
					fact_revision: 1,
					config_generation: generation,
					credential_generation: generation,
					feature: feature.clone(),
					operation: "PutGetHead".into(),
					state: state.into(),
					evidence_level: "functional_positive".into(),
					limits_json: b"{}".to_vec(),
					config_identity: current.config_identity.clone(),
					credential_identity: current.credential_identity.clone(),
					clock: Some(p::Clock {
						utc_ms: utc,
						site_id: producer.as_bytes().to_vec(),
						action_id: Uuid::new_v4().as_bytes().to_vec(),
						..Default::default()
					}),
					..Default::default()
				})),
			});
		}
		for index in if reverse { [1, 0] } else { [0, 1] } {
			p::projections::apply(&tx, db.context, &values[index], 1, Uuid::new_v4()).await.unwrap();
		}
		assert_eq!(
			tx.query_one("SELECT state FROM capability_evidence WHERE source_id=$1 AND feature=$2", &[&source, &feature])
				.await
				.unwrap()
				.get::<_, String>(0),
			"forbidden",
			"local generation counters must not change the causal winner, reverse={reverse}"
		);
	}
	tx.commit().await.unwrap();
}
