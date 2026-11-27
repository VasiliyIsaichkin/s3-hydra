use super::reconcile::Fixture;
use futures_util::FutureExt;
use s3_hydra::{
	recovery::{
		self,
		operations::{self, Enqueue},
		worker::Worker,
	},
	runtime::config::{CommandKind, Config},
};
use serde_json::json;
use std::{panic::AssertUnwindSafe, sync::Arc};
use uuid::Uuid;
#[tokio::test]
async fn p13_s3_reconstruction_keeps_identical_versions_markers_and_resumes_each_page_on_a_new_worker() {
	let f = Fixture::load();
	let physical = format!("p13-history-{}", Uuid::new_v4().simple());
	let native = f.native(&physical);
	native.client.create_bucket().bucket(&physical).send().await.unwrap();
	let result=AssertUnwindSafe(async {
		native.client.put_bucket_versioning().bucket(&physical).versioning_configuration(aws_sdk_s3::types::VersioningConfiguration::builder().status(aws_sdk_s3::types::BucketVersioningStatus::Enabled).build()).send().await.unwrap();
		for key in ["equal + %.jpg","equal + %.jpg","marker + %.jpg"] {native.client.put_object().bucket(&physical).key(key).metadata("history","preserved").body(b"identical payload".to_vec().into()).send().await.unwrap();}
		native.client.delete_object().bucket(&physical).key("marker + %.jpg").send().await.unwrap();
		let(db,service,bucket,_,sources)=super::cache::setup_with_source(&native.descriptor,&f.access,&f.secret).await;
		let cfg=Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap()).unwrap().validate(CommandKind::Serve).unwrap();
		recovery::reconstruction::arm(&cfg,&db.pool).await.unwrap();service.management.recovery.check(&**db.pool.get().await.unwrap()).await.unwrap();
		let id=Uuid::new_v4();operations::enqueue(&db.pool,&Enqueue{id,local:db.context.site,remote:None,kind:"s3_preview".into(),expected_generation:1,decision_generation:1,body:json!({"reason":"full owned version history","buckets":[{"bucketId":bucket,"policy":"source_priority","sourceOrder":[sources[0].id],"importHistory":true}]})}).await.unwrap();
		for _ in 0..100 {
			let worker=Worker{management:service.management.clone(),objects:Some(service.clone()),peer:None,memory:Arc::new(tokio::sync::Semaphore::new(32*1024*1024)),instance:Uuid::new_v4()};worker.pending().await.unwrap();
			if db.pool.get().await.unwrap().query_one("SELECT phase='complete' FROM hydra.recovery_operation WHERE id=$1", &[&id]).await.unwrap().get::<_,bool>(0) {break;}
		}
		let revision:Uuid=db.pool.get().await.unwrap().query_one("SELECT revision FROM hydra.s3_recovery_preview WHERE id=$1 AND state='ready'", &[&id]).await.unwrap().get(0);
		let apply=Uuid::new_v4();operations::enqueue(&db.pool,&Enqueue{id:apply,local:db.context.site,remote:None,kind:"s3_apply".into(),expected_generation:1,decision_generation:1,body:json!({"reason":"apply history","previewId":id,"previewRevision":revision,"confirmUnversionedLoss":false})}).await.unwrap();
		for _ in 0..100 {
			let worker=Worker{management:service.management.clone(),objects:Some(service.clone()),peer:None,memory:Arc::new(tokio::sync::Semaphore::new(32*1024*1024)),instance:Uuid::new_v4()};worker.pending().await.unwrap();
			if db.pool.get().await.unwrap().query_one("SELECT phase='complete' FROM hydra.recovery_operation WHERE id=$1", &[&apply]).await.unwrap().get::<_,bool>(0) {break;}
		}
		let c=db.pool.get().await.unwrap();
		assert!(c.query_one("SELECT hydra.native_work_enabled()", &[]).await.unwrap().get::<_,bool>(0));
		assert_eq!(c.query_one("SELECT count(*) FROM object_revision", &[]).await.unwrap().get::<_,i64>(0),4);
		assert_eq!(c.query_one("SELECT count(DISTINCT logical_version_id) FROM object_revision WHERE key_bytes=$1", &[&"equal + %.jpg".as_bytes()]).await.unwrap().get::<_,i64>(0),2,"equal payloads do not collapse distinct native versions");
		assert_eq!(c.query_one("SELECT h.state FROM object_head h WHERE key_bytes=$1", &[&"marker + %.jpg".as_bytes()]).await.unwrap().get::<_,String>(0),"deleted");
		assert_eq!(c.query_one("SELECT count(*) FROM local_projection_fact WHERE kind='object_commit'", &[]).await.unwrap().get::<_,i64>(0),4,"all imported history is publishable to peers, not just heads");
		assert_eq!(c.query_one("SELECT count(*) FROM native_version_alias", &[]).await.unwrap().get::<_,i64>(0),4);
		assert_eq!(native.client.list_object_versions().bucket(&physical).send().await.unwrap().versions().len(),3);
	}).catch_unwind().await;
	let list = native.client.list_object_versions().bucket(&physical).send().await.unwrap();
	for v in list.versions() {
		native
			.client
			.delete_object()
			.bucket(&physical)
			.key(v.key().unwrap())
			.version_id(v.version_id().unwrap())
			.send()
			.await
			.unwrap();
	}
	for v in list.delete_markers() {
		native
			.client
			.delete_object()
			.bucket(&physical)
			.key(v.key().unwrap())
			.version_id(v.version_id().unwrap())
			.send()
			.await
			.unwrap();
	}
	native.client.delete_bucket().bucket(&physical).send().await.unwrap();
	if let Err(panic) = result {
		std::panic::resume_unwind(panic);
	}
}
