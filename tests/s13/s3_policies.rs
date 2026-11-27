use super::{api, reconcile::Fixture};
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
use std::{net::SocketAddr, panic::AssertUnwindSafe, sync::Arc};
use uuid::Uuid;
struct Stop(tokio::task::AbortHandle);
impl Drop for Stop {
	fn drop(&mut self) {
		self.0.abort();
	}
}
#[tokio::test]
async fn p13_s3_recovery_all_three_policies_manual_http_and_explicit_unversioned_loss_confirmation() {
	let f = Fixture::load();
	let names = [format!("p13-pa-{}", Uuid::new_v4().simple()), format!("p13-pb-{}", Uuid::new_v4().simple())];
	let a = f.native(&names[0]);
	let b = f.native(&names[1]);
	for n in [&a, &b] {
		n.client.create_bucket().bucket(&n.descriptor.bucket).send().await.unwrap();
	}
	let key = "policy + %.jpg";
	let result=AssertUnwindSafe(async {
		for(n,bytes)in [(&a,b"original-a".as_slice()),(&b,b"original-b".as_slice())] {n.client.put_object().bucket(&n.descriptor.bucket).key(key).content_type("image/jpeg").body(bytes.to_vec().into()).send().await.unwrap();}
		let native_a=*a.client.list_objects_v2().bucket(&a.descriptor.bucket).send().await.unwrap().contents()[0].last_modified().unwrap();
		let native_b=*b.client.list_objects_v2().bucket(&b.descriptor.bucket).send().await.unwrap().contents()[0].last_modified().unwrap();
		for policy in ["source_priority","native_last_modified","manual"] {
			let(db,service,bucket,profile,sources)=super::cache::setup_with_source(&a.descriptor,&f.access,&f.secret).await;
			let secondary=Uuid::new_v4();let c=db.pool.get().await.unwrap();
			c.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,config_generation) VALUES($1,$2,$2,$3,'us-east-1','path',$4,17)", &[&secondary,&b.descriptor.endpoint,&b.descriptor.bucket,&profile]).await.unwrap();
			c.execute("INSERT INTO bucket_source(id,bucket_id,source_id,read_priority,applied_state) VALUES(gen_random_uuid(),$1,$2,1,'initializing')", &[&bucket,&secondary]).await.unwrap();drop(c);
			let cfg=Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap()).unwrap().validate(CommandKind::Serve).unwrap();
			recovery::reconstruction::arm(&cfg,&db.pool).await.unwrap();service.management.recovery.check(&**db.pool.get().await.unwrap()).await.unwrap();
			let id=Uuid::new_v4();operations::enqueue(&db.pool,&Enqueue{id,local:db.context.site,remote:None,kind:"s3_preview".into(),expected_generation:1,decision_generation:1,body:json!({"reason":"owned policies","buckets":[{"bucketId":bucket,"policy":policy,"sourceOrder":[sources[0].id,secondary],"importHistory":false}]})}).await.unwrap();
			let worker=Worker{management:service.management.clone(),objects:Some(service.clone()),peer:None,memory:Arc::new(tokio::sync::Semaphore::new(32*1024*1024)),instance:Uuid::new_v4()};
			for _ in 0..100 {worker.pending().await.unwrap();if db.pool.get().await.unwrap().query_one("SELECT phase='complete' FROM hydra.recovery_operation WHERE id=$1", &[&id]).await.unwrap().get::<_,bool>(0) {break;}}
			let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let address=listener.local_addr().unwrap();let router=s3_hydra::management::router(service.management.clone());
			let server=tokio::spawn(async move {axum::serve(listener,router.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap();});let _stop=Stop(server.abort_handle());
			let admin=api::session(&db,true).await;let reader=api::session(&db,false).await;
			let path=format!("/recovery/s3/previews/{id}");
			let(_,mut dto)=api::call((address,&service.management),"GET",&path,json!({}),&reader,None,Uuid::new_v4()).await;
			if policy=="manual" {
				assert_eq!(dto["state"],"conflicts");
				let(status,page)=api::call((address,&service.management),"GET",&format!("{path}/conflicts?pageSize=1"),json!({}),&reader,None,Uuid::new_v4()).await;assert_eq!(status,200);
				let item=&page["items"][0];let picked=item["candidates"].as_array().unwrap().iter().find(|c|c["sourceId"]==secondary.to_string()).unwrap();
				let body=json!({"previewRevision":dto["revision"],"bucketId":bucket,"keyBase64":item["keyBase64"],"candidateId":picked["id"],"reason":"choose secondary explicitly"});let rev=dto["revision"].as_str().unwrap();let idem=Uuid::new_v4();
				assert_eq!(api::call((address,&service.management),"POST",&format!("{path}/resolutions"),body.clone(),&reader,Some(rev),idem).await.0,403);
				let (status,resolved)=api::call((address,&service.management),"POST",&format!("{path}/resolutions"),body.clone(),&admin,Some(rev),idem).await;assert_eq!(status,200,"{resolved}");
				let retry=api::call((address,&service.management),"POST",&format!("{path}/resolutions"),body,&admin,Some(rev),idem).await;assert_eq!(retry,(200,resolved.clone()));dto=resolved;
			}
			assert_eq!(dto["state"],"ready");let rev=dto["revision"].as_str().unwrap();
			let body=json!({"previewRevision":rev,"confirmUnversionedLoss":false,"reason":"apply verified recovery"});
			let(status,denied)=api::call((address,&service.management),"POST",&format!("{path}/apply"),body.clone(),&admin,Some(rev),Uuid::new_v4()).await;assert_eq!(status,409);assert_eq!(denied["code"],"LossConfirmationRequired");
			let mut body=body;body["confirmUnversionedLoss"]=json!(true);
			let(status,accepted)=api::call((address,&service.management),"POST",&format!("{path}/apply"),body,&admin,Some(rev),Uuid::new_v4()).await;assert_eq!(status,202,"{accepted}");let apply=Uuid::parse_str(accepted["id"].as_str().unwrap()).unwrap();
			for _ in 0..100 {worker.pending().await.unwrap();if db.pool.get().await.unwrap().query_one("SELECT phase='complete' FROM hydra.recovery_operation WHERE id=$1", &[&apply]).await.unwrap().get::<_,bool>(0) {break;}}
			let c=db.pool.get().await.unwrap();let selected:Uuid=c.query_one("SELECT r.origin_source_id FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1", &[&bucket]).await.unwrap().get(0);
			if policy=="source_priority" {assert_eq!(selected,sources[0].id);} else if policy=="manual" {assert_eq!(selected,secondary);} else {
				assert_eq!(selected,if native_b>native_a {secondary} else {sources[0].id},"independent native LIST timestamps, stable source order on a tie");
			}
			drop(c);
			for(n,expected)in [(&a,b"original-a".as_slice()),(&b,b"original-b".as_slice())] {assert_eq!(n.client.get_object().bucket(&n.descriptor.bucket).key(key).send().await.unwrap().body.collect().await.unwrap().into_bytes().as_ref(),expected,"preview/apply alone never writes S3");}
		}
	}).catch_unwind().await;
	for n in [&a, &b] {
		n.client.delete_object().bucket(&n.descriptor.bucket).key(key).send().await.unwrap();
		n.client.delete_bucket().bucket(&n.descriptor.bucket).send().await.unwrap();
	}
	if let Err(panic) = result {
		std::panic::resume_unwind(panic);
	}
}
