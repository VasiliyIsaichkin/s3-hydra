use super::support::{Database, evidence};
use s3_hydra::replication::{self as p, apply, capture, journal, receive};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn p11_null_visibility_can_wait_for_later_fact() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let key = b"null-overwrite".to_vec();
	let old = Uuid::new_v4();
	let new = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'null-order')", &[&bucket])
		.await
		.unwrap();
	for revision in [old, new] {
		tx.execute(
			"INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site) VALUES($1,$2,$3,$4,$5,'put',$6)",
			&[&revision, &bucket, &key, &Sha256::digest(&key).to_vec(), &Uuid::new_v4(), &db.context.site],
		)
		.await
		.unwrap();
	}
	tx.execute(
		"INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id) VALUES($1,$2,$3,'null')",
		&[&old, &bucket, &key],
	)
	.await
	.unwrap();
	for (revision, removed, fact) in [(new, false, 1), (old, true, 2)] {
		let action = Uuid::new_v4();
		let clock = p::clock::next(db.context.site, action, None).unwrap();
		let payload = p::EventPayload {
			record: Some(p::event_payload::Record::VersionProjection(p::VersionProjection {
				revision_id: revision.as_bytes().to_vec(),
				fact_revision: fact,
				wire_version_id: "null".into(),
				removed,
				removed_at_us: 1793650000000000,
				clock: Some(clock.clone()),
				..Default::default()
			})),
		};
		journal::append(&tx, db.context, action, action, "version_projection", &payload, &clock, None)
			.await
			.unwrap();
	}
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&db.context.site])
		.await
		.unwrap();
	drop(c);
	let Some(p::journal_result::Result::Batch(batch)) = journal::pull(&db.pool, epoch, 0, 100, 1048576).await.unwrap().result else {
		panic!()
	};
	let receiver = journal::Context {
		site: db.secondary,
		..db.context
	};
	receive::accept(&db.pool, receiver, db.context.site, &batch, Duration::from_secs(86400))
		.await
		.unwrap();
	assert_eq!(
		apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap(),
		1,
		"later removal must be applicable without quarantining the earlier null replacement"
	);
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&db.context.site])
			.await
			.unwrap()
			.get::<_, String>(0),
		"connected"
	);
	c.execute("UPDATE inbox_event SET lease_until=NULL", &[]).await.unwrap();
	drop(c);
	assert_eq!(apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap(), 1);
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one(
			"SELECT revision_id FROM object_version WHERE bucket_id=$1 AND key_bytes=$2 AND removed_at IS NULL",
			&[&bucket, &key]
		)
		.await
		.unwrap()
		.get::<_, Uuid>(0),
		new
	);
	evidence("T11-CATALOG:native-null");
}

#[tokio::test]
async fn p11_source_binding_and_catalog_barrier() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let source = Uuid::new_v4();
	let binding = Uuid::new_v4();
	let profile = Uuid::new_v4();
	let material = Uuid::new_v4();
	let secret = Uuid::new_v4();
	let policy = Uuid::new_v4();
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute(
		"INSERT INTO virtual_bucket(id,client_name,inventory_complete,policy_revision) VALUES($1,'p11-ready',true,$2)",
		&[&bucket, &policy],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext) VALUES($1,'provider_key',$2,'credential_aead_v1',$3,$4,$5)",
		&[&secret, &material, &db.keyring.active, &vec![0u8; 12], &vec![0u8; 32]],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind) VALUES($1,'p11-ready-key',$2,'provider')",
		&[&material, &secret],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO backend_credential(profile_id,key_material_id,label) VALUES($1,$2,'P11')",
		&[&profile, &material],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,applied_connection,applied_config_generation,applied_credential_generation) VALUES($1,'https://localhost:10','https://localhost:10','local-a','test','path',$2,$3,0,0)",&[&source,&profile,&json!({"endpoint":"https://localhost:10","bucket":"local-a","region":"test","addressingStyle":"path","verifyTls":true})]).await.unwrap();
	tx.execute(
		"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state) VALUES($1,$2,$3,'active')",
		&[&binding, &bucket, &source],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,evidence_level,verified_at,probe_version,reason) VALUES($1,0,0,'GetObject','reading','supported','functional_positive',clock_timestamp(),'unit','Positive control')",&[&source]).await.unwrap();
	tx.execute("INSERT INTO native_policy_application(bucket_id,source_id,desired_revision,applied_revision,desired,actual,state,request_phase,config_generation,credential_generation,applied_at,actual_checked_at) VALUES($1,$2,$3,$3,$4,$4,'applied','complete',0,0,clock_timestamp(),clock_timestamp())",&[&bucket,&source,&policy,&json!({"cors":{"rules":[]}})]).await.unwrap();
	capture::source(&tx, db.context, source).await.unwrap();
	capture::binding(&tx, db.context, binding).await.unwrap();
	capture::catalog(&tx, db.context, bucket).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	drop(c);
	let Some(p::journal_result::Result::Batch(batch)) = journal::pull(&db.pool, epoch, 0, 100, 1048576).await.unwrap().result else {
		panic!()
	};
	let c = db.owner.get().await.unwrap();
	c.batch_execute("TRUNCATE capability_evidence,native_policy_application CASCADE; UPDATE source_connection SET applied_connection=NULL,applied_config_generation=NULL,applied_credential_generation=NULL; UPDATE bucket_source SET applied_state='initializing'; UPDATE virtual_bucket SET inventory_complete=false").await.unwrap();
	c.execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,evidence_level,verified_at,probe_version,reason) VALUES($1,0,0,'GetBucketVersioning','native_never_enabled','supported','configuration_read',clock_timestamp(),'old','superseded')",&[&source]).await.unwrap();
	c.execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,evidence_level,verified_at,probe_version,reason,peer_event_clock) VALUES($1,0,0,'GetObject','future','supported','functional_positive',clock_timestamp(),'future','arrived before an older readiness',ROW(9223372036854775807::bigint,0::bigint,$2,$3)::action_clock)",&[&source,&db.context.site,&Uuid::new_v4()]).await.unwrap();
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&db.context.site])
		.await
		.unwrap();
	drop(c);
	let receiver = journal::Context {
		site: db.secondary,
		..db.context
	};
	receive::accept(&db.pool, receiver, db.context.site, &batch, Duration::from_secs(86400))
		.await
		.unwrap();
	assert_eq!(apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap(), batch.events.len());
	let c = db.pool.get().await.unwrap();
	assert_eq!(
		c.query_one(
			"SELECT count(*) FROM capability_evidence WHERE source_id=$1 AND feature='native_never_enabled'",
			&[&source]
		)
		.await
		.unwrap()
		.get::<_, i64>(0),
		0,
		"readiness replaces the exact active evidence set"
	);
	let row=c.query_one("SELECT s.applied_config_generation::bigint,s.applied_credential_generation::bigint,b.applied_state,v.inventory_complete,(SELECT state FROM native_policy_application WHERE bucket_id=$1 AND source_id=$2) FROM source_connection s JOIN bucket_source b ON b.source_id=s.id JOIN virtual_bucket v ON v.id=b.bucket_id WHERE v.id=$1 AND s.id=$2",&[&bucket,&source]).await.unwrap();
	assert_eq!(row.get::<_, i64>(0), 0);
	assert_eq!(row.get::<_, i64>(1), 0);
	assert_eq!(row.get::<_, String>(2), "active");
	assert_eq!(
		c.query_one("SELECT count(*) FROM capability_evidence WHERE source_id=$1 AND feature='future'", &[&source])
			.await
			.unwrap()
			.get::<_, i64>(0),
		1,
		"older readiness cannot erase a future fact"
	);
	drop(c);
	{
		let mut c = db.pool.get().await.unwrap();
		let tx = c.transaction().await.unwrap();
		let payload = p::EventPayload {
			record: Some(p::event_payload::Record::CapabilityEvidence(p::CapabilityEvidence {
				source_id: source.as_bytes().to_vec(),
				feature: "native_never_enabled".into(),
				operation: "GetBucketVersioning".into(),
				state: "supported".into(),
				evidence_level: "configuration_read".into(),
				limits_json: b"{}".to_vec(),
				clock: Some(p::Clock {
					utc_ms: 1,
					site_id: db.context.site.as_bytes().to_vec(),
					action_id: Uuid::new_v4().as_bytes().to_vec(),
					..Default::default()
				}),
				fact_revision: 1,
				..Default::default()
			})),
		};
		p::projections::apply(&tx, receiver, &payload, 0, epoch).await.unwrap();
		assert_eq!(
			tx.query_one(
				"SELECT count(*) FROM capability_evidence WHERE source_id=$1 AND feature='native_never_enabled'",
				&[&source]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
			0,
			"late evidence cannot resurrect an obsolete mode"
		);
	}
	assert!(row.get::<_, bool>(3));
	assert_eq!(
		row.get::<_, Option<String>>(4),
		Some("applied".into()),
		"native readback state must arrive with binding facts"
	);
	evidence("T11-READY:source-evidence");
	evidence("T11-READY:generations");
	evidence("T11-READY:binding-active");
	evidence("T11-READY:catalog-barrier");
}

#[tokio::test]
async fn p11_versions_aliases_tombstones_and_stale_facts() {
	let db = Database::fresh(true).await;
	let bucket = Uuid::new_v4();
	let source = Uuid::new_v4();
	let revision = Uuid::new_v4();
	let version = Uuid::new_v4();
	let alias = Uuid::new_v4();
	let key = "фото % +/./a.jpg".as_bytes();
	let hash = Sha256::digest(b"photo bytes").to_vec();
	let metadata =
		json!({"content_type":"image/jpeg","content_encoding":null,"content_disposition":null,"cache_control":"max-age=10","metadata":{"owner":"test"}});
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p11-catalog')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost:10','https://localhost:10','local-a','test','path')",&[&source]).await.unwrap();
	tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,bytes_count,sha256,logical_etag,logical_last_modified,metadata,origin_source_id,policy_context,logical_order) VALUES($1,$2,$3,$4,$5,'put',11,$6,'\"etag\"','2026-11-02 12:00:00.123456+00',$7,$8,'{}',1)",&[&revision,&bucket,&key,&Sha256::digest(key).to_vec(),&version,&hash,&metadata,&source]).await.unwrap();
	tx.execute(
		"INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id,history_order) VALUES($1,$2,$3,$4,-1)",
		&[&revision, &bucket, &key, &version.to_string()],
	)
	.await
	.unwrap();
	tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,verified_size,verified_hash,state) VALUES($1,$2,$3,'native-version','\"native\"',11,$4,'verified')",&[&revision,&source,&version,&hash]).await.unwrap();
	tx.execute(
		"INSERT INTO native_version_alias(id,revision_id,source_id,native_version_id,native_etag) VALUES($1,$2,$3,'native-version','\"native\"')",
		&[&alias, &revision, &source],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state) VALUES($1,$2,$3,$4,'live')",
		&[&bucket, &key, &Sha256::digest(key).to_vec(), &revision],
	)
	.await
	.unwrap();
	capture::object(&tx, db.context, revision, Uuid::new_v4()).await.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let c = db.pool.get().await.unwrap();
	let epoch: Uuid = c.query_one("SELECT epoch FROM publication_state", &[]).await.unwrap().get(0);
	drop(c);
	let Some(p::journal_result::Result::Batch(batch)) = journal::pull(&db.pool, epoch, 0, 100, 1048576).await.unwrap().result else {
		panic!()
	};
	let c = db.owner.get().await.unwrap();
	{
		use prost::Message;
		let head = batch
			.events
			.iter()
			.find_map(|raw| {
				let envelope = p::JournalEvent::decode(raw.as_slice()).unwrap();
				match p::EventPayload::decode(envelope.payload_bytes.as_slice()).unwrap().record {
					Some(p::event_payload::Record::HeadProjection(v)) => Some(v),
					_ => None,
				}
			})
			.unwrap();
		assert!(
			head.dependencies
				.iter()
				.any(|d| d.kind == "version_projection" && d.identity == revision.to_string()),
			"current head must wait for logical version visibility"
		);
	}
	c.batch_execute("TRUNCATE object_revision CASCADE").await.unwrap();
	c.execute("INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous')", &[&db.context.site])
		.await
		.unwrap();
	drop(c);
	let receiver = journal::Context {
		site: db.secondary,
		..db.context
	};
	receive::accept(&db.pool, receiver, db.context.site, &batch, Duration::from_secs(86400))
		.await
		.unwrap();
	let applied = apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap();
	assert_eq!(applied, batch.events.len());
	let c = db.pool.get().await.unwrap();
	let row=c.query_one("SELECT r.sha256,r.metadata,(extract(epoch FROM r.logical_last_modified)*1000000)::bigint,r.origin_site,r.origin_source_id,v.history_order::bigint,h.head_revision_id FROM object_revision r JOIN object_version v ON v.revision_id=r.id JOIN object_head h ON h.head_revision_id=r.id WHERE r.id=$1",&[&revision]).await.unwrap();
	assert_eq!(row.get::<_, Vec<u8>>(0), hash);
	assert_eq!(row.get::<_, serde_json::Value>(1), metadata);
	assert_eq!(row.get::<_, i64>(2), 1793620800123456);
	assert_eq!(row.get::<_, Option<Uuid>>(3), None);
	assert_eq!(row.get::<_, Uuid>(4), source);
	assert_eq!(row.get::<_, i64>(5), -1);
	assert_eq!(row.get::<_, Uuid>(6), revision);
	evidence("T11-CATALOG:import-latest");
	let copied: Uuid = c
		.query_one("SELECT materialization_id FROM native_version_alias WHERE id=$1", &[&alias])
		.await
		.unwrap()
		.get(0);
	assert_eq!(copied, alias);
	drop(c);
	// A locally unknown head cannot be silently selected away by a peer fact.
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let unexpected = Uuid::new_v4();
	tx.execute(
		"INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site) VALUES($1,$2,$3,$4,$5,'put',$6)",
		&[&unexpected, &bucket, &key, &Sha256::digest(key).to_vec(), &Uuid::new_v4(), &db.secondary],
	)
	.await
	.unwrap();
	tx.execute(
		"UPDATE object_head SET head_revision_id=$3 WHERE bucket_id=$1 AND key_bytes=$2",
		&[&bucket, &key, &unexpected],
	)
	.await
	.unwrap();
	let mut head = batch
		.events
		.iter()
		.filter_map(|raw| {
			use prost::Message;
			let envelope = p::JournalEvent::decode(raw.as_slice()).unwrap();
			let payload = p::EventPayload::decode(envelope.payload_bytes.as_slice()).unwrap();
			match payload.record {
				Some(p::event_payload::Record::HeadProjection(v)) => Some(v),
				_ => None,
			}
		})
		.next()
		.unwrap();
	head.fact_revision += 1;
	// Preserve the stored P11 head contract in this compatibility control;
	// newly captured P12 heads intentionally use the v2 reducer instead.
	head.contract_version = 0;
	for dependency in &mut head.dependencies {
		dependency.producer_site_id.clear();
	}
	let action = Uuid::new_v4();
	let clock = p::clock::next(db.context.site, action, None).unwrap();
	head.clock = Some(clock.clone());
	journal::append(
		&tx,
		db.context,
		action,
		action,
		"head_projection",
		&p::EventPayload {
			record: Some(p::event_payload::Record::HeadProjection(head)),
		},
		&clock,
		None,
	)
	.await
	.unwrap();
	tx.commit().await.unwrap();
	drop(c);
	journal::publish(&db.pool, 100).await.unwrap();
	let Some(p::journal_result::Result::Batch(next)) = journal::pull(&db.pool, epoch, batch.events.len() as u64, 100, 1048576).await.unwrap().result else {
		panic!()
	};
	receive::accept(&db.pool, receiver, db.context.site, &next, Duration::from_secs(86400))
		.await
		.unwrap();
	assert_eq!(apply::pending_batch(&db.pool, receiver, &db.keyring).await.unwrap(), 1);
	let c = db.pool.get().await.unwrap();
	let row=c.query_one("SELECT head_revision_id,state,(SELECT count(*) FROM peer_pending_conflict WHERE bucket_id=$1 AND key_bytes=$2) FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",&[&bucket,&key]).await.unwrap();
	assert_eq!(row.get::<_, String>(1), "conflict", "unexpected local head must remain a pending conflict");
	assert_eq!(row.get::<_, Uuid>(0), unexpected);
	assert_eq!(row.get::<_, i64>(2), 1);
	evidence("T11-CATALOG:bytes-metadata");
	evidence("T11-CATALOG:aliases");
}
