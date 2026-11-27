use super::support::Database;
use s3_hydra::replication::{self as p, facts};
use uuid::Uuid;

#[tokio::test]
async fn p12_fact_counters_are_local_to_producer() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let bucket = Uuid::new_v4();
	let payload = |site: Uuid, utc_ms| p::EventPayload {
		record: Some(p::event_payload::Record::CatalogReady(p::CatalogReady {
			bucket_id: bucket.as_bytes().to_vec(),
			fact_revision: 1,
			clock: Some(p::Clock {
				utc_ms,
				logical_counter: 0,
				site_id: site.as_bytes().to_vec(),
				action_id: bucket.as_bytes().to_vec(),
			}),
			..Default::default()
		})),
	};
	assert!(
		facts::newer(&tx, db.context.site, "catalog_ready", &bucket.to_string(), 1, &payload(db.context.site, 20))
			.await
			.unwrap()
	);
	assert!(
		!facts::newer(&tx, db.secondary, "catalog_ready", &bucket.to_string(), 1, &payload(db.secondary, 10))
			.await
			.unwrap(),
		"late older producer must not overwrite a newer effective fact"
	);
	assert!(
		facts::newer(&tx, db.secondary, "catalog_ready", &bucket.to_string(), 2, &payload(db.secondary, 30))
			.await
			.unwrap()
	);
	assert!(
		facts::newer(&tx, db.secondary, "catalog_ready", &bucket.to_string(), 2, &payload(db.secondary, 31))
			.await
			.is_err(),
		"same origin revision cannot equivocate"
	);
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p12_dependencies_cannot_borrow_another_producers_counter() {
	let db = Database::fresh(true).await;
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	let bucket = Uuid::new_v4();
	let revision = Uuid::new_v4();
	let key = b"dependency.jpg".to_vec();
	tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p12-dependency')", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode) VALUES($1,'primary_site','off')",
		&[&bucket],
	)
	.await
	.unwrap();
	tx.execute(
		"INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,logical_version_id,kind,origin_site) VALUES($1,$2,$3,$4,$1,'put',$5)",
		&[&revision, &bucket, &key, &vec![0u8; 32], &db.context.site],
	)
	.await
	.unwrap();
	let version = |site| p::EventPayload {
		record: Some(p::event_payload::Record::VersionProjection(p::VersionProjection {
			revision_id: revision.as_bytes().to_vec(),
			fact_revision: 1,
			wire_version_id: revision.to_string(),
			clock: Some(p::clock::next(site, Uuid::new_v4(), None).unwrap()),
			..Default::default()
		})),
	};
	facts::received(&tx, db.context.site, "version_projection", &revision.to_string(), 1, &version(db.context.site))
		.await
		.unwrap();
	let head = p::EventPayload {
		record: Some(p::event_payload::Record::HeadProjection(p::HeadProjection {
			bucket_id: bucket.as_bytes().to_vec(),
			object_key: key,
			head_revision_id: revision.as_bytes().to_vec(),
			state: "live".into(),
			fact_revision: 1,
			contract_version: 2,
			clock: Some(p::clock::next(db.context.site, Uuid::new_v4(), None).unwrap()),
			dependencies: vec![p::FactDependency {
				kind: "version_projection".into(),
				identity: revision.to_string(),
				revision: 1,
				producer_site_id: db.secondary.as_bytes().to_vec(),
			}],
			..Default::default()
		})),
	};
	tx.batch_execute("SAVEPOINT missing_dependency").await.unwrap();
	assert!(p::projections::apply(&tx, db.context, &head, 1, Uuid::new_v4()).await.is_err());
	tx.batch_execute("ROLLBACK TO SAVEPOINT missing_dependency; RELEASE SAVEPOINT missing_dependency")
		.await
		.unwrap();
	facts::received(&tx, db.secondary, "version_projection", &revision.to_string(), 1, &version(db.secondary))
		.await
		.unwrap();
	p::projections::apply(&tx, db.context, &head, 1, Uuid::new_v4()).await.unwrap();
	assert_eq!(
		tx.query_one("SELECT head_revision_id FROM object_head WHERE bucket_id=$1", &[&bucket])
			.await
			.unwrap()
			.get::<_, Uuid>(0),
		revision
	);
	tx.commit().await.unwrap();
}
