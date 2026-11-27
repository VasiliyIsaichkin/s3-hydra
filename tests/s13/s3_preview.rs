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
async fn p13_s3_only_preview_reads_owned_native_data_but_never_imports_or_changes_it() {
	native_preview(false, false).await;
}
#[tokio::test]
async fn p13_s3_only_apply_publishes_a_verified_catalog_and_preserves_foreign_mpu() {
	native_preview(true, false).await;
}
#[tokio::test]
async fn p13_s3_only_stale_preview_keeps_catalog_inert_without_overwriting_the_new_native_object() {
	native_preview(true, true).await;
}
async fn native_preview(apply: bool, stale: bool) {
	let f = Fixture::load();
	let physical = format!("p13-preview-{}", Uuid::new_v4().simple());
	let native = f.native(&physical);
	native.client.create_bucket().bucket(&physical).send().await.unwrap();
	let key = "фото + %25/商品.jpg";
	let outcome = AssertUnwindSafe(async {
		native.client.put_object().bucket(&physical).key(key).content_type("image/jpeg").metadata("oracle","preview").body(b"original preview bytes".to_vec().into()).send().await.unwrap();
		let foreign = native.client.create_multipart_upload().bucket(&physical).key("foreign-upload").send().await.unwrap().upload_id.unwrap();
		let (db,service,bucket,_,sources) = super::cache::setup_with_source(&native.descriptor,&f.access,&f.secret).await;
		let config=Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap()).unwrap().validate(CommandKind::Serve).unwrap();
		recovery::reconstruction::arm(&config,&db.pool).await.unwrap();
		service.management.recovery.check(&**db.pool.get().await.unwrap()).await.unwrap();
		let id=Uuid::new_v4();
		operations::enqueue(&db.pool,&Enqueue{id,local:db.context.site,remote:None,kind:"s3_preview".into(),expected_generation:1,decision_generation:1,body:json!({"reason":"owned native readonly recovery","buckets":[{"bucketId":bucket,"policy":"source_priority","sourceOrder":[sources[0].id],"importHistory":false}]})}).await.unwrap();
		let worker=Worker{management:service.management.clone(),objects:Some(service.clone()),peer:None,memory:Arc::new(tokio::sync::Semaphore::new(32*1024*1024)),instance:Uuid::new_v4()};
		let mut ready=false;
		for _ in 0..100 {
			worker.pending().await.expect("native preview must progress in bounded readonly pages");
			let c=db.pool.get().await.unwrap();
			let phase:String=c.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&id]).await.unwrap().get(0);
			if phase=="complete" { ready=true;break; }
		}
		assert!(ready);
		let c=db.pool.get().await.unwrap();
		assert_eq!(c.query_one("SELECT count(*) FROM object_revision", &[]).await.unwrap().get::<_,i64>(0),0,"preview is not ordinary initial import");
		let r=c.query_one("SELECT key_bytes,payload_sha256,properties FROM hydra.s3_recovery_candidate WHERE preview_id=$1", &[&id]).await.unwrap();
		assert_eq!(r.get::<_,Vec<u8>>(0),key.as_bytes());
		use sha2::{Digest,Sha256};
		assert_eq!(r.get::<_,Vec<u8>>(1),Sha256::digest(b"original preview bytes").to_vec());
		assert_eq!(r.get::<_,serde_json::Value>(2)["metadata"]["oracle"],"preview");
		assert_eq!(c.query_one("SELECT count(*) FROM hydra.s3_recovery_unknown_mpu WHERE preview_id=$1", &[&id]).await.unwrap().get::<_,i64>(0),1);
		assert!(!c.query_one("SELECT hydra.native_work_enabled()", &[]).await.unwrap().get::<_,bool>(0));
		drop(c);
		assert_eq!(native.client.get_object().bucket(&physical).key(key).send().await.unwrap().body.collect().await.unwrap().into_bytes().as_ref(),b"original preview bytes");
		assert!(native.client.list_parts().bucket(&physical).key("foreign-upload").upload_id(&foreign).send().await.is_ok(),"unknown MPU is never aborted by preview");
		if apply {
			let revision:Uuid=db.pool.get().await.unwrap().query_one("SELECT revision FROM hydra.s3_recovery_preview WHERE id=$1", &[&id]).await.unwrap().get(0);
			if stale { native.client.put_object().bucket(&physical).key(key).body(b"changed after preview".to_vec().into()).send().await.unwrap(); }
			let apply_id=Uuid::new_v4();
			operations::enqueue(&db.pool,&Enqueue{id:apply_id,local:db.context.site,remote:None,kind:"s3_apply".into(),expected_generation:1,decision_generation:1,body:json!({"reason":"apply owned recovery","previewId":id,"previewRevision":revision,"confirmUnversionedLoss":false})}).await.unwrap();
			let mut done=false;let mut rejected=false;
			for _ in 0..100 {
				match worker.pending().await {
					Ok(_) => {},
					Err(s3_hydra::state::StateError::Peer("S3_RECOVERY_NATIVE_CHANGED")) if stale => {rejected=true;break;},
					Err(error) => panic!("apply must be resumable without native mutation: {error:?}")
				}
				let phase:String=db.pool.get().await.unwrap().query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&apply_id]).await.unwrap().get(0);
				if phase=="complete" {done=true;break;}
			}
			if stale {
				assert!(rejected);assert!(!done);
				assert_eq!(db.pool.get().await.unwrap().query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&apply_id]).await.unwrap().get::<_,String>(0), "failed", "an irreversibly stale preview must not retry forever");
				assert_eq!(db.pool.get().await.unwrap().query_one("SELECT state FROM hydra.s3_recovery_preview WHERE id=$1", &[&id]).await.unwrap().get::<_,String>(0), "stale", "release the unfinished-preview slot when rejecting an outdated selection");
				assert!(!db.pool.get().await.unwrap().query_one("SELECT hydra.native_work_enabled()", &[]).await.unwrap().get::<_,bool>(0));
				assert_eq!(db.pool.get().await.unwrap().query_one("SELECT count(*) FROM object_revision", &[]).await.unwrap().get::<_,i64>(0),0);
			} else {
				assert!(done);
				let plan=s3_hydra::objects::get::plan(&service,bucket,key,None).await.unwrap();
				assert_eq!(plan.sha,Sha256::digest(b"original preview bytes").to_vec());
				let mut body=s3_hydra::objects::get::open(service.clone(),&plan,false).await.unwrap().unwrap();
				use futures_util::StreamExt;
				let mut bytes=Vec::new();while let Some(chunk)=body.next().await {bytes.extend_from_slice(&chunk.unwrap());}
				assert_eq!(bytes,b"original preview bytes");
			}
			assert!(native.client.list_parts().bucket(&physical).key("foreign-upload").upload_id(&foreign).send().await.is_ok());
		}
		native.client.abort_multipart_upload().bucket(&physical).key("foreign-upload").upload_id(foreign).send().await.unwrap();
	}).catch_unwind().await;
	// Test owns this bucket, not the service. Remove fixture data even after a RED.
	let uploads = native.client.list_multipart_uploads().bucket(&physical).send().await.unwrap();
	for upload in uploads.uploads() {
		native
			.client
			.abort_multipart_upload()
			.bucket(&physical)
			.key(upload.key().unwrap())
			.upload_id(upload.upload_id().unwrap())
			.send()
			.await
			.unwrap();
	}
	native.client.delete_object().bucket(&physical).key(key).send().await.unwrap();
	native.client.delete_bucket().bucket(&physical).send().await.unwrap();
	if let Err(panic) = outcome {
		std::panic::resume_unwind(panic);
	}
}
