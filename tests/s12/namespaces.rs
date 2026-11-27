use super::support::Database;
use s3_hydra::replication as p;
use uuid::Uuid;

#[tokio::test]
async fn p12_exclusive_binding_and_primary_conflicts_keep_both_uuids() {
	for primary in [false, true] {
		for reverse in [false, true] {
			let db = Database::fresh(true).await;
			let mut c = db.pool.get().await.unwrap();
			let tx = c.transaction().await.unwrap();
			let buckets = [Uuid::new_v4(), Uuid::new_v4()];
			let sources = [Uuid::new_v4(), Uuid::new_v4()];
			let ids = [Uuid::new_v4(), Uuid::new_v4()];
			for n in 0..2 {
				tx.execute(
					"INSERT INTO virtual_bucket(id,client_name) VALUES($1,$2)",
					&[&buckets[n], &format!("p12-binding-{n}")],
				)
				.await
				.unwrap();
				tx.execute(
					"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
					&[&buckets[n]],
				)
				.await
				.unwrap();
				tx.execute(
					"INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,$2,$2,'test','test','path')",
					&[&sources[n], &format!("https://localhost:{}", 400 + n)],
				)
				.await
				.unwrap();
			}
			let mut groups = Vec::new();
			for (n, site) in [db.context.site, db.secondary].into_iter().enumerate() {
				let context = p::control::next(&tx, p::journal::Context { site, ..db.context }).await.unwrap();
				let action = Uuid::new_v4();
				let clock = p::clock::next(site, action, None).unwrap();
				let fields = serde_json::json!({"bucket_id":buckets[if primary{0}else{n}],"source_id":sources[if primary{n}else{0}],"observe_external":false,"read_priority":0,"desired_enabled":true,"admitted_capability_revision":null,"public_revision":Uuid::new_v4(),"mode_epoch":"1","scan_interval_seconds":"86400"});
				let fields = fields.as_object().unwrap();
				groups.push(
					fields
						.iter()
						.enumerate()
						.map(|(index, (name, value))| p::ConfigMutation {
							action_id: action.as_bytes().to_vec(),
							entity_id: ids[n].as_bytes().to_vec(),
							entity_type: "bindings".into(),
							field_path: name.clone(),
							entity_generation: 1,
							action_group_index: index as u32,
							action_group_count: fields.len() as u32,
							clock: Some(clock.clone()),
							control: Some(context.clone()),
							value: Some(p::config_mutation::Value::ValidatedJson(serde_json::to_vec(value).unwrap())),
							..Default::default()
						})
						.collect::<Vec<_>>(),
				);
			}
			for n in if reverse { [1, 0] } else { [0, 1] } {
				p::control::apply_group(&tx, db.context, &db.keyring, &groups[n])
					.await
					.unwrap_or_else(|e| panic!("primary={primary}, reverse={reverse}, index={n}: {e:?}"));
			}
			assert_eq!(
				tx.query_one("SELECT count(DISTINCT entity_id) FROM control_proposal WHERE entity_type='bindings'", &[])
					.await
					.unwrap()
					.get::<_, i64>(0),
				2,
				"both identities and their history survive"
			);
			assert_eq!(
				tx.query_one(
					"SELECT state FROM control_action WHERE producer_site=$1 AND action_id=$2",
					&[&db.secondary, &Uuid::from_slice(&groups[1][0].action_id).unwrap()]
				)
				.await
				.unwrap()
				.get::<_, String>(0),
				"blocked"
			);
			assert_eq!(
				tx.query_one(
					"SELECT count(*) FROM bucket_source WHERE desired_enabled AND NOT configuration_blocked AND read_priority=0",
					&[]
				)
				.await
				.unwrap()
				.get::<_, i64>(0),
				1
			);
			tx.commit().await.unwrap();
		}
	}
}

#[tokio::test]
async fn p12_namespace_projection_converges_in_both_arrival_orders() {
	for kind in ["buckets", "keys", "sources"] {
		for reverse in [false, true] {
			let db = Database::fresh(true).await;
			let mut c = db.pool.get().await.unwrap();
			let tx = c.transaction().await.unwrap();
			let ids = [Uuid::from_u128(1), Uuid::from_u128(2)];
			for (n, id) in ids.iter().enumerate() {
				match kind {
					"buckets" => {
						tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,$2)", &[id, &format!("p12-name-{n}")])
							.await
							.unwrap();
					}
					"sources" => {
						let endpoint = format!("https://localhost:{}", 100 + n);
						tx.execute(
							"INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,$2,$2,'test','test','path')",
							&[id, &endpoint],
						)
						.await
						.unwrap();
					}
					"keys" => {
						let secret = Uuid::new_v4();
						let sc = s3_hydra::security::SecretContext {
							installation: db.context.installation,
							id: secret,
							owner: *id,
							purpose: "own_key".into(),
						};
						let e = db.keyring.encrypt(&sc, &secrecy::SecretString::from("P12-namespace-test-canary")).unwrap();
						tx.execute(
							"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext) VALUES($1,'own_key',$2,'credential_aead_v1',$3,$4,$5)",
							&[&secret, id, &e.key_id, &e.nonce, &e.ciphertext],
						)
						.await
						.unwrap();
						tx.execute(
							"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind) VALUES($1,$2,$3,'own')",
							&[id, &format!("P12-FAKE-{n}"), &secret],
						)
						.await
						.unwrap();
					}
					_ => unreachable!(),
				}
				p::config::capture(&tx, &db.keyring, kind, *id, Uuid::new_v4()).await.unwrap();
			}
			let fields = match kind {
				"buckets" => vec![("client_name", "p12-shared")],
				"keys" => vec![("access_key_id", "P12-FAKE-SHARED")],
				_ => vec![("endpoint", "https://localhost:333"), ("normalized_endpoint", "https://localhost:333")],
			};
			let mut groups = Vec::new();
			for (index, site) in [db.context.site, db.secondary].into_iter().enumerate() {
				let context = p::control::next(&tx, p::journal::Context { site, ..db.context }).await.unwrap();
				let action = Uuid::new_v4();
				let clock = p::clock::next(site, action, None).unwrap();
				groups.push(
					fields
						.iter()
						.enumerate()
						.map(|(n, (field, value))| p::ConfigMutation {
							action_id: action.as_bytes().to_vec(),
							entity_id: ids[index].as_bytes().to_vec(),
							entity_type: kind.into(),
							field_path: (*field).into(),
							entity_generation: 2,
							action_group_count: fields.len() as u32,
							action_group_index: n as u32,
							clock: Some(clock.clone()),
							control: Some(context.clone()),
							value: Some(p::config_mutation::Value::ValidatedJson(serde_json::to_vec(value).unwrap())),
							..Default::default()
						})
						.collect::<Vec<_>>(),
				);
			}
			for index in if reverse { [1, 0] } else { [0, 1] } {
				p::control::apply_group(&tx, db.context, &db.keyring, &groups[index])
					.await
					.unwrap_or_else(|e| panic!("{kind}, reverse={reverse}: {e:?}"));
			}
			let (table, column) = match kind {
				"buckets" => ("virtual_bucket", "client_name"),
				"keys" => ("key_material", "access_key_id"),
				_ => ("source_connection", "normalized_endpoint"),
			};
			let actual: String = tx
				.query_one(&format!("SELECT {column} FROM {table} WHERE id=$1"), &[&ids[0]])
				.await
				.unwrap()
				.get(0);
			assert_eq!(actual, fields.last().unwrap().1);
			assert_eq!(
				tx.query_one(
					"SELECT state FROM control_action WHERE producer_site=$1 AND action_id=$2",
					&[&db.secondary, &Uuid::from_slice(&groups[1][0].action_id).unwrap()]
				)
				.await
				.unwrap()
				.get::<_, String>(0),
				"blocked"
			);
			tx.commit().await.unwrap();
		}
	}
}
