use super::support::Database;
use prost::Message;
use s3_hydra::replication as p;
use uuid::Uuid;

#[tokio::test]
async fn p12_disjoint_fields_change_aggregate_etag_and_policy_identity() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let bucket = Uuid::new_v4();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-revision')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	p::config::capture(&tx, &db.keyring, "policies", bucket, Uuid::new_v4()).await.unwrap();
	let (source, profile, key, secret) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
	tx.execute(
		"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext) VALUES($1,'provider_key',$2,'credential_aead_v1',$3,$4,$5)",
		&[&secret, &key, &Uuid::new_v4(), &vec![1u8; 12], &vec![1u8; 16]],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind) VALUES($1,'P12-POLICY-FAKE',$2,'provider')",
		&[&key, &secret],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO backend_credential(profile_id,key_material_id,label) VALUES($1,$2,'P12')",
		&[&profile, &key],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id) VALUES($1,'https://localhost:510','https://localhost:510','own','test','path',$2)",&[&source,&profile]).await.unwrap();
	tx.execute(
		"INSERT INTO bucket_source(id,bucket_id,source_id,read_priority,applied_state) VALUES($1,$2,$3,0,'active')",
		&[&Uuid::new_v4(), &bucket, &source],
	)
	.await
	.unwrap();
	p::policy_projection::schedule(&tx, bucket).await.unwrap();
	tx.execute(
		"UPDATE native_policy_application SET state='applied',applied_revision=desired_revision,request_phase='complete' WHERE bucket_id=$1",
		&[&bucket],
	)
	.await
	.unwrap();
	let mut groups = Vec::new();
	for (site, fields) in [
		(
			db.context.site,
			vec![
				("buckets", "display_name", serde_json::json!("primary label")),
				("policies", "conflict_mode", serde_json::json!("time_order")),
			],
		),
		(
			db.secondary,
			vec![
				("buckets", "client_name", serde_json::json!("p12-merged-name")),
				("policies", "native_settings", serde_json::json!({"cors":[]})),
			],
		),
	] {
		let action = Uuid::new_v4();
		let context = p::control::next(&tx, p::journal::Context { site, ..db.context }).await.unwrap();
		let clock = p::clock::next(site, action, None).unwrap();
		let mut fields = fields;
		fields.push(("buckets", "public_revision", serde_json::json!(Uuid::new_v4())));
		fields.push(("buckets", "policy_revision", serde_json::json!(Uuid::new_v4())));
		groups.push(
			fields
				.iter()
				.enumerate()
				.map(|(index, (kind, name, value))| p::ConfigMutation {
					action_id: action.as_bytes().to_vec(),
					entity_id: bucket.as_bytes().to_vec(),
					entity_type: (*kind).into(),
					field_path: (*name).into(),
					entity_generation: 2,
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
	tx.batch_execute("SAVEPOINT projection_orders").await.unwrap();
	p::control::apply_group(&tx, db.context, &db.keyring, &groups[0]).await.unwrap();
	let first = tx
		.query_one("SELECT public_revision,policy_revision FROM virtual_bucket WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	p::control::apply_group(&tx, db.context, &db.keyring, &groups[1]).await.unwrap();
	let merged = tx
		.query_one("SELECT public_revision,policy_revision FROM virtual_bucket WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	assert_ne!(
		first.get::<_, Uuid>(0),
		merged.get::<_, Uuid>(0),
		"disjoint remote field changes invalidate the previous If-Match token"
	);
	assert_ne!(
		first.get::<_, Uuid>(1),
		merged.get::<_, Uuid>(1),
		"native settings cannot reuse an older policy identity"
	);
	let job = tx
		.query_one(
			"SELECT desired->'nativeSettings',state,applied_revision IS DISTINCT FROM desired_revision FROM native_policy_application WHERE bucket_id=$1",
			&[&bucket],
		)
		.await
		.unwrap();
	assert_eq!(job.get::<_, serde_json::Value>(0), serde_json::json!({"cors":[]}));
	assert_eq!(job.get::<_, String>(1), "pending");
	assert!(job.get::<_, bool>(2), "old applied settings cannot be relabeled as newly applied");
	tx.batch_execute("ROLLBACK TO SAVEPOINT projection_orders").await.unwrap();
	for n in [1, 0] {
		p::control::apply_group(&tx, db.context, &db.keyring, &groups[n]).await.unwrap();
	}
	assert_eq!(
		tx.query_one("SELECT policy_revision FROM virtual_bucket WHERE id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, Uuid>(0),
		merged.get::<_, Uuid>(1),
		"the barrier identity is independent of delivery order"
	);
}

#[tokio::test]
async fn p12_grants_only_merge_invalidates_a_primary_rename_etag() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let bucket = Uuid::new_v4();
	let principal = Uuid::new_v4();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-grant-etag')", &[&bucket])
		.await
		.unwrap();
	tx.execute("INSERT INTO s3_principal(id,label,state) VALUES($1,'P12 grant','active')", &[&principal])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_grant(principal_id,bucket_id,mode,simple_access,operations) VALUES($1,$2,'simple','read_write','{}')",
		&[&principal, &bucket],
	)
	.await
	.unwrap();
	p::config::capture(&tx, &db.keyring, "principals", principal, Uuid::new_v4()).await.unwrap();
	let mut groups = Vec::new();
	for (site, field, value) in [
		(db.context.site, "label", serde_json::json!("P12 primary rename")),
		(
			db.secondary,
			"grants",
			serde_json::json!([{"bucket_id":bucket,"mode":"simple","simple_access":"read_only","operations":[]}]),
		),
	] {
		let context = p::control::next(&tx, p::journal::Context { site, ..db.context }).await.unwrap();
		let action = Uuid::new_v4();
		let clock = p::clock::next(site, action, None).unwrap();
		let values = [(field, value), ("public_revision", serde_json::json!(Uuid::new_v4()))];
		groups.push(
			values
				.into_iter()
				.enumerate()
				.map(|(i, (field, value))| p::ConfigMutation {
					action_id: action.as_bytes().to_vec(),
					entity_id: principal.as_bytes().to_vec(),
					entity_type: "principals".into(),
					field_path: field.into(),
					entity_generation: 2,
					action_group_index: i as u32,
					action_group_count: 2,
					clock: Some(clock.clone()),
					control: Some(context.clone()),
					value: Some(p::config_mutation::Value::ValidatedJson(serde_json::to_vec(&value).unwrap())),
					..Default::default()
				})
				.collect::<Vec<_>>(),
		);
	}
	p::control::apply_group(&tx, db.context, &db.keyring, &groups[0]).await.unwrap();
	let old: Uuid = tx
		.query_one("SELECT public_revision FROM s3_principal WHERE id=$1", &[&principal])
		.await
		.unwrap()
		.get(0);
	p::control::apply_group(&tx, db.context, &db.keyring, &groups[1]).await.unwrap();
	assert_ne!(
		tx.query_one("SELECT public_revision FROM s3_principal WHERE id=$1", &[&principal])
			.await
			.unwrap()
			.get::<_, Uuid>(0),
		old
	);
}

#[tokio::test]
async fn p12_current_selection_date_changes_without_rewriting_version_time() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let bucket = Uuid::new_v4();
	let key = b"p12-selection-date";
	let a = Uuid::new_v4();
	let b = Uuid::new_v4();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-selection-date')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','on')",
		&[&bucket],
	)
	.await
	.unwrap();
	for (id, site, utc) in [(a, db.context.site, 1000i64), (b, db.secondary, 2000)] {
		tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site,logical_last_modified,clock) VALUES($1,$2,$3,$4,$1,'put',$5,to_timestamp($6::bigint::double precision),ROW($6::bigint,0::bigint,$5,$1)::action_clock)",&[&id,&bucket,&&key[..],&vec![0u8;32],&site,&utc]).await.unwrap();
	}
	assert_eq!(p::heads::merge(&tx, db.context, bucket, key, &[a, b]).await.unwrap(), a);
	let old: i64 = tx
		.query_one(
			"SELECT floor(extract(epoch FROM selection_modified_at))::bigint FROM object_head WHERE bucket_id=$1",
			&[&bucket],
		)
		.await
		.unwrap()
		.get(0);
	let bytes: Vec<u8> = tx
		.query_one("SELECT payload FROM outbox_event WHERE event_type='head_resolution' LIMIT 1", &[])
		.await
		.unwrap()
		.get(0);
	let Some(p::event_payload::Record::HeadResolution(proposal)) = p::EventPayload::decode(bytes.as_slice()).unwrap().record else {
		panic!("resolution payload")
	};
	tx.batch_execute("SAVEPOINT timestamp_views").await.unwrap();
	let mut times = Vec::new();
	for reverse in [false, true] {
		for extra in if reverse { [3, 1] } else { [1, 3] } {
			let mut value = proposal.clone();
			value.selection_last_modified_us = value.selection_last_modified_us.saturating_add(extra * 1_000_000);
			value.selection_clock.as_mut().unwrap().site_id = db.secondary.as_bytes().to_vec();
			p::resolution::apply(&tx, db.context, &value).await.unwrap();
		}
		times.push(
			tx.query_one(
				"SELECT (extract(epoch FROM selection_modified_at)*1000000)::bigint FROM object_head WHERE bucket_id=$1",
				&[&bucket],
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
		);
		tx.batch_execute("ROLLBACK TO SAVEPOINT timestamp_views").await.unwrap();
	}
	assert_eq!(times[0], times[1], "both decision timestamp delivery orders converge");
	assert_eq!(times[0], proposal.selection_last_modified_us + 3_000_000);
	p::clock::observe(&p::Clock {
		utc_ms: old.saturating_add(2).saturating_mul(1000),
		..Default::default()
	});
	tx.execute("UPDATE bucket_policy SET conflict_mode='time_order' WHERE bucket_id=$1", &[&bucket])
		.await
		.unwrap();
	assert_eq!(p::heads::merge(&tx, db.context, bucket, key, &[b, a]).await.unwrap(), b);
	let new: i64 = tx
		.query_one(
			"SELECT floor(extract(epoch FROM selection_modified_at))::bigint FROM object_head WHERE bucket_id=$1",
			&[&bucket],
		)
		.await
		.unwrap()
		.get(0);
	assert!(new > old, "current LastModified/If-Modified-Since must distinguish a changed selection");
	assert_eq!(
		tx.query_one(
			"SELECT extract(epoch FROM logical_last_modified)::bigint FROM object_revision WHERE id=$1",
			&[&a]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		1000
	);
}
