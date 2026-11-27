//! Actual owned MinIO success followed by a real PG finalize failure. This is
//! deliberately separate from the earlier synthetic-receipt evidence.
use super::{cache, reconcile::Fixture};
use futures_util::FutureExt;
use s3_hydra::{
	objects::{
		model::{PayloadFacts, Properties, VerifiedReplica},
		state,
	},
	state::{native_receipts, projection::Candidate},
};
use sha2::{Digest, Sha256};
use std::panic::AssertUnwindSafe;
use uuid::Uuid;

#[tokio::test]
async fn p13_actual_native_put_survives_cutover_and_pg_finalize_failure_without_replay() {
	cutover(false, false).await;
}
#[tokio::test]
async fn p13_actual_native_copy_survives_cutover_and_pg_finalize_failure_without_replay() {
	cutover(true, false).await;
}

#[tokio::test]
async fn p13_actual_native_delete_survives_cutover_and_pg_finalize_failure_without_replay() {
	cutover(false, true).await;
}

async fn cutover(copy: bool, delete_after: bool) {
	let f = Fixture::load();
	let physical = format!("p13-cutover-{}", Uuid::new_v4().simple());
	let raw = f.native(&physical);
	raw.client.create_bucket().bucket(&physical).send().await.expect("owned native fixture");
	let key = "фото + %25.jpg";
	let outcome = AssertUnwindSafe(async {
		let body = b"independent native cutover photo bytes";
		let seed = raw
			.client
			.put_object()
			.bucket(&physical)
			.key("fixture-seed.jpg")
			.content_type("image/jpeg")
			.metadata("oracle", "native-cutover")
			.body(body.to_vec().into())
			.send()
			.await
			.unwrap();
		let (db, service, bucket, _, sources) = cache::setup_with_source(&raw.descriptor, &f.access, &f.secret).await;
		let source = &sources[0];
		let facts = PayloadFacts {
			size: body.len() as i64,
			sha256: Sha256::digest(body).to_vec(),
			etag: seed.e_tag().unwrap().to_owned(),
			properties: Properties {
				content_type: Some("image/jpeg".into()),
				metadata: std::collections::HashMap::from([("oracle".into(), "native-cutover".into())]),
				..Default::default()
			},
		};
		let lease = state::prepare(&service, bucket, key, [13; 32]).await.unwrap();
		let attempt = state::attempt(&service, &lease, source).await.unwrap();
		state::ready(&service, attempt, &facts, &Default::default()).await.unwrap();
		state::phase(&service, attempt, "publish_armed", None).await.unwrap();
		state::phase(&service, attempt, "publish_dispatched", None).await.unwrap();
		let native_etag = if copy {
			source
				.native
				.client
				.copy_object()
				.bucket(&physical)
				.key(key)
				.copy_source(format!("{physical}/fixture-seed.jpg"))
				.send()
				.await
				.unwrap()
				.copy_object_result()
				.unwrap()
				.e_tag()
				.unwrap()
				.to_owned()
		} else {
			source
				.native
				.client
				.put_object()
				.bucket(&physical)
				.key(key)
				.content_type("image/jpeg")
				.metadata("oracle", "native-cutover")
				.body(body.to_vec().into())
				.send()
				.await
				.unwrap()
				.e_tag()
				.unwrap()
				.to_owned()
		};
		assert_eq!(native_etag, facts.etag);
		let candidate = Candidate::begin(&db.pool, 1, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
		candidate.clone_local(&db.pool).await.unwrap();
		candidate.activate(&db.pool).await.unwrap();
		let owner = db.owner.get().await.unwrap();
		owner
			.batch_execute("REVOKE UPDATE ON hydra_projection_2.mutation_attempt FROM hydra_runtime")
			.await
			.unwrap();
		let receipt = VerifiedReplica {
			verification_token: None,
			attempt,
			source: source.id,
			native_version: None,
			native_etag,
			config_generation: source.config,
			credential_generation: source.credential,
		};
		assert!(
			state::completed(&service, &lease, &facts, &receipt).await.is_err(),
			"controlled PG failure must happen after the real native success"
		);
		owner
			.batch_execute("GRANT UPDATE ON hydra_projection_2.mutation_attempt TO hydra_runtime")
			.await
			.unwrap();
		drop(owner);
		assert_eq!(native_receipts::restore(&db.pool, 4).await.unwrap(), 1);
		let committed = state::commit_verified(&service, &lease, &facts, &receipt).await.unwrap();
		let c = db.pool.get().await.unwrap();
		assert_eq!(c.projection_generation(), Some(2));
		assert_eq!(
			c.query_one(
				"SELECT verified_hash FROM replica_state WHERE revision_id=$1 AND source_id=$2",
				&[&committed.revision, &source.id]
			)
			.await
			.unwrap()
			.get::<_, Vec<u8>>(0),
			facts.sha256
		);
		assert_eq!(
			c.query_one("SELECT count(*) FROM mutation_attempt WHERE operation_id=$1", &[&lease.operation])
				.await
				.unwrap()
				.get::<_, i64>(0),
			1,
			"metadata recovery may not allocate a second native attempt"
		);
		assert_eq!(
			c.query_one("SELECT restored_generation FROM hydra.native_response_receipt WHERE attempt_id=$1", &[&attempt])
				.await
				.unwrap()
				.get::<_, i64>(0),
			2
		);
		let object = raw.client.get_object().bucket(&physical).key(key).send().await.unwrap();
		assert_eq!(object.metadata().unwrap().get("oracle").map(String::as_str), Some("native-cutover"));
		assert_eq!(object.body.collect().await.unwrap().into_bytes().as_ref(), body);
		drop(c);
		if delete_after {
			use s3_hydra::{objects::delete_state, state::types::OperationKind};
			let fresh = service.registry.sources(&service, bucket).await.unwrap();
			let source = &fresh[0];
			let deletion = state::prepare_kind(&service, bucket, key, [14; 32], OperationKind::Delete).await.unwrap();
			let attempt = state::attempt(&service, &deletion, source).await.unwrap();
			state::phase(&service, attempt, "publish_armed", None).await.unwrap();
			state::phase(&service, attempt, "publish_dispatched", None).await.unwrap();
			let response = source.native.client.delete_object().bucket(&physical).key(key).send().await.unwrap();
			let candidate = Candidate::begin(&db.pool, 2, Uuid::new_v4(), Uuid::new_v4()).await.unwrap();
			candidate.clone_local(&db.pool).await.unwrap();
			candidate.activate(&db.pool).await.unwrap();
			let owner = db.owner.get().await.unwrap();
			owner
				.batch_execute("REVOKE UPDATE ON hydra_projection_1.mutation_attempt FROM hydra_runtime")
				.await
				.unwrap();
			let receipt = delete_state::Receipt {
				attempt,
				source: source.id,
				config: source.config,
				credential: source.credential,
				version: response.version_id().map(str::to_owned),
				marker: response.delete_marker() == Some(true),
				absent: false,
			};
			assert!(delete_state::completed(&service, &deletion, &receipt).await.is_err());
			owner
				.batch_execute("GRANT UPDATE ON hydra_projection_1.mutation_attempt TO hydra_runtime")
				.await
				.unwrap();
			drop(owner);
			assert!(native_receipts::restore(&db.pool, 4).await.unwrap() >= 1);
			delete_state::commit(&service, &deletion, &receipt).await.unwrap();
			let c = db.pool.get().await.unwrap();
			assert_eq!(c.projection_generation(), Some(3));
			assert_eq!(
				c.query_one("SELECT state FROM object_head WHERE bucket_id=$1 AND key_bytes=$2", &[&bucket, &key.as_bytes()])
					.await
					.unwrap()
					.get::<_, String>(0),
				"deleted"
			);
			assert_eq!(
				c.query_one("SELECT count(*) FROM mutation_attempt WHERE operation_id=$1", &[&deletion.operation])
					.await
					.unwrap()
					.get::<_, i64>(0),
				1
			);
			assert_eq!(
				c.query_one(
					"SELECT restored_generation FROM hydra.native_response_receipt WHERE attempt_id=$1 AND stage='delete'",
					&[&attempt]
				)
				.await
				.unwrap()
				.get::<_, i64>(0),
				3
			);
			let absent = raw.client.get_object().bucket(&physical).key(key).send().await;
			use aws_sdk_s3::error::ProvideErrorMetadata;
			assert!(
				absent.is_err_and(|e| e.code() == Some("NoSuchKey")),
				"the raw native object must remain deleted after metadata recovery"
			);
		}
	})
	.catch_unwind()
	.await;
	let mut clean = true;
	for owned in [key, "fixture-seed.jpg"] {
		clean &= raw.client.delete_object().bucket(&physical).key(owned).send().await.is_ok();
	}
	clean &= raw.client.delete_bucket().bucket(&physical).send().await.is_ok();
	assert!(clean, "owned native cutover fixture cleanup");
	if let Err(panic) = outcome {
		std::panic::resume_unwind(panic)
	}
}
