use super::support::Database;
use futures_util::FutureExt;
use futures_util::StreamExt;
use s3_hydra::{
	recovery::{
		operations::{self, Enqueue},
		worker::Worker,
	},
	sources::{Descriptor, Native},
};
use secrecy::SecretString;
use serde::Deserialize;
use serde_json::json;
use std::{panic::AssertUnwindSafe, sync::Arc};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Fixture {
	run_id: Uuid,
	endpoint: String,
	ca_path: String,
	pub(super) access: String,
	pub(super) secret: String,
}
impl Fixture {
	pub(super) fn load() -> Self {
		let f: Self = serde_json::from_str(&std::env::var("HYDRA_P13_NATIVE_FIXTURE").expect("owned local fixture required")).unwrap();
		assert!(!f.run_id.is_nil());
		let url = url::Url::parse(&f.endpoint).unwrap();
		assert_eq!(url.scheme(), "https");
		assert_eq!(url.host_str(), Some("localhost"));
		assert!(url.port().is_some());
		f
	}
	pub(super) fn native(&self, bucket: &str) -> Native {
		Native::new_data(
			&Descriptor {
				endpoint: self.endpoint.clone(),
				bucket: bucket.into(),
				region: "us-east-1".into(),
				path_style: true,
			},
			&self.access,
			SecretString::from(self.secret.clone()),
			Some(&std::fs::read(&self.ca_path).unwrap()),
		)
		.unwrap()
	}
}

async fn bind(db: &Database, bucket: Uuid, source: Uuid, generation: i64) {
	let mut c = db.pool.get().await.unwrap();
	let tx = c.transaction().await.unwrap();
	tx.execute("INSERT INTO observation_checkpoint(source_id,binding_id,config_generation,credential_generation,scan_id,baseline,mode_epoch,baseline_epoch,next_scan_at,next_run_at) SELECT b.source_id,b.id,17,$3,gen_random_uuid(),'{\"schemaVersion\":1}',b.mode_epoch,b.mode_epoch,clock_timestamp()+interval '24 hours',clock_timestamp()+interval '24 hours' FROM bucket_source b WHERE b.bucket_id=$1 AND b.source_id=$2", &[&bucket,&source,&generation]).await.unwrap();
	tx.commit().await.unwrap();
}

#[tokio::test]
async fn p13_rejoin_reconciliation_enumerates_a_real_native_source_and_accepts_on_changes() {
	native_reconciliation(Case {
		observe: true,
		..Default::default()
	})
	.await;
}

#[tokio::test]
async fn p13_rejoin_off_still_enumerates_native_namespace_without_importing_unknown_keys() {
	native_reconciliation(Case::default()).await;
}

#[tokio::test]
async fn p13_rejoin_versioned_off_enumerates_all_versions_and_markers_without_importing() {
	native_reconciliation(Case {
		versioned: true,
		..Default::default()
	})
	.await;
}

#[tokio::test]
async fn p13_rejoin_versioned_on_keeps_equal_payload_versions_and_delete_markers() {
	native_reconciliation(Case {
		observe: true,
		versioned: true,
		..Default::default()
	})
	.await;
}

#[tokio::test]
async fn p13_rejoin_one_unavailable_binding_does_not_starve_other_native_walks() {
	native_reconciliation(Case {
		outage: true,
		..Default::default()
	})
	.await;
}

#[tokio::test]
async fn p13_rejoin_input_generation_change_restarts_only_the_affected_binding() {
	native_reconciliation(Case {
		change_inputs: true,
		..Default::default()
	})
	.await;
}

#[derive(Default)]
pub(super) struct Case {
	observe: bool,
	versioned: bool,
	outage: bool,
	change_inputs: bool,
	dirty: bool,
	sibling_bad_config: bool,
	independent_observer: bool,
	extra_objects: usize,
	pub(super) failure: Option<&'static str>,
}
impl Case {
	pub(super) fn failed(failure: &'static str) -> Self {
		Self {
			failure: Some(failure),
			extra_objects: 1,
			..Default::default()
		}
	}
}

#[tokio::test]
#[ignore = "owned P13 acceptance native scale, run explicitly"]
async fn p13_native_10000_objects_walk_is_bounded_and_off_does_not_import_unknown_keys() {
	native_reconciliation(Case {
		extra_objects: 10_000,
		..Default::default()
	})
	.await;
}

#[tokio::test]
async fn p13_rejoin_a_bad_sibling_config_does_not_block_the_healthy_source_walk() {
	native_reconciliation(Case {
		outage: true,
		sibling_bad_config: true,
		..Default::default()
	})
	.await;
}

#[tokio::test]
async fn p13_rejoin_accounts_late_catalog_changes_without_restarting_the_native_walk() {
	native_reconciliation(Case {
		observe: true,
		dirty: true,
		..Default::default()
	})
	.await;
}

#[tokio::test]
async fn p13_rejoin_observer_continues_between_parent_claims_but_rejects_a_stale_decision() {
	native_reconciliation(Case {
		independent_observer: true,
		..Default::default()
	})
	.await;
}

pub(super) async fn native_reconciliation(case: Case) {
	let Case {
		observe,
		versioned,
		outage,
		change_inputs,
		dirty,
		sibling_bad_config,
		independent_observer,
		extra_objects,
		failure,
	} = case;
	let f = Fixture::load();
	let physical = format!("p13-{}", Uuid::new_v4().simple());
	let native = f.native(&physical);
	assert!(
		native.client.create_bucket().bucket(&physical).send().await.is_ok(),
		"owned fixture bucket creation failed"
	);
	let key = "фото + %25/商品.jpg";
	let result = AssertUnwindSafe(async {
		futures_util::stream::iter(0..extra_objects).for_each_concurrent(8, |index| {
			let client=native.client.clone();let physical=&physical;
			async move {client.put_object().bucket(physical).key(format!("scale-{index:06}.jpg")).body(vec![13;64].into()).send().await.unwrap();}
		}).await;
		if versioned {
			native
				.client
				.put_bucket_versioning()
				.bucket(&physical)
				.versioning_configuration(
					aws_sdk_s3::types::VersioningConfiguration::builder()
						.status(aws_sdk_s3::types::BucketVersioningStatus::Enabled)
						.build(),
				)
				.send()
				.await
				.expect("owned fixture versioning");
		}
		assert!(
			native
				.client
				.put_object()
				.bucket(&physical)
				.key(key)
				.content_type("image/jpeg")
				.metadata("oracle", "p13-native")
				.body(b"owned p13 photo bytes".to_vec().into())
				.send()
				.await
				.is_ok(),
			"owned fixture seed failed"
		);
		if versioned {
			native
				.client
				.put_object()
				.bucket(&physical)
				.key(key)
				.content_type("image/jpeg")
				.metadata("oracle", "p13-native")
				.body(b"owned p13 photo bytes".to_vec().into())
				.send()
				.await
				.unwrap();
			native
				.client
				.put_object()
				.bucket(&physical)
				.key("marker.jpg")
				.body(b"marker history".to_vec().into())
				.send()
				.await
				.unwrap();
			native.client.delete_object().bucket(&physical).key("marker.jpg").send().await.unwrap();
		}
		let (db, service, bucket, profile, sources) = super::cache::setup_with_source(&native.descriptor, &f.access, &f.secret).await;
		if versioned && observe {
			let journal = s3_hydra::sources::journal::Journal::start(db.pool.clone(), sources[0].id, sources[0].config, sources[0].credential)
				.await
				.unwrap();
			let mut probe = s3_hydra::sources::probe::Probe {
				native: &native,
				journal: &journal,
				evidence: Vec::new(),
			};
			probe.history().await.expect("history positive/negative controls on the owned fixture");
			probe.cleanup().await.expect("all owned history probe versions must be removed before recovery");
		}
		if versioned {
			db.pool
				.get()
				.await
				.unwrap()
				.execute(
					"UPDATE bucket_policy SET versioning_mode='on',effective_versioning='enabled' WHERE bucket_id=$1",
					&[&bucket],
				)
				.await
				.unwrap();
		}
		db.pool
			.get()
			.await
			.unwrap()
			.execute("UPDATE bucket_source SET observe_external=$2 WHERE bucket_id=$1", &[&bucket, &observe])
			.await
			.unwrap();
		bind(&db, bucket, sources[0].id, sources[0].credential).await;
		if outage {
			let other=if sibling_bad_config{bucket}else{Uuid::new_v4()};let broken=Uuid::new_v4();
			let mut c=db.pool.get().await.unwrap();let tx=c.transaction().await.unwrap();
			if !sibling_bad_config {
			tx.execute("INSERT INTO virtual_bucket(id,client_name,inventory_complete) VALUES($1,'p13-unavailable',true)", &[&other]).await.unwrap();
			tx.execute("INSERT INTO bucket_policy(bucket_id,conflict_mode,versioning_mode,effective_versioning) VALUES($1,'time_order','off','never_enabled')", &[&other]).await.unwrap();
			}
			tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,config_generation,applied_config_generation,applied_credential_generation) VALUES($1,'https://localhost:1','https://localhost:1','unavailable','us-east-1','path',$2,17,17,$3)", &[&broken,&profile,&sources[0].credential]).await.unwrap();
			tx.execute("INSERT INTO bucket_source(id,bucket_id,source_id,applied_state,read_priority,observe_external) VALUES($1,$2,$3,'active',$4,false)", &[&Uuid::from_u128(1),&other,&broken,&if sibling_bad_config{1i32}else{0i32}]).await.unwrap();
			if sibling_bad_config {tx.execute("UPDATE source_connection SET applied_config_generation=16 WHERE id=$1", &[&broken]).await.unwrap();}
			tx.commit().await.unwrap();drop(c);
			bind(&db,other,broken,sources[0].credential).await;
		}
		let epoch = Uuid::new_v4();
		db.pool
			.get()
			.await
			.unwrap()
			.execute(
				"UPDATE peer_state SET remote_epoch=$2,mode='manual_rejoin_required',gate_reason='ABSENCE_THRESHOLD' WHERE remote_site_id=$1",
				&[&db.secondary, &epoch],
			)
			.await
			.unwrap();
		let id = Uuid::new_v4();
		let instance = Uuid::new_v4();
		operations::enqueue(
			&db.pool,
			&Enqueue {
				id,
				local: db.context.site,
				remote: Some(db.secondary),
				kind: "rejoin_journal".into(),
				expected_generation: 1,
				decision_generation: 1,
				body: json!({"reason":"owned native reconciliation"}),
			},
		)
		.await
		.unwrap();
		let lease = operations::claim(&db.pool, instance).await.unwrap().unwrap();
		operations::advance(&db.pool, &lease, "reconcile", &json!({"journalEpoch":epoch,"journalThrough":"0"}))
			.await
			.unwrap();
		operations::release(&db.pool, &lease).await.unwrap();
		let worker = Worker {
			management: service.management.clone(),
			objects: Some(service),
			peer: None,
			memory: Arc::new(tokio::sync::Semaphore::new(32 * 1024 * 1024)),
			instance,
		};
		if let Some(failure) = failure {
			super::reconcile_faults::inject(&worker, &db, id, sources[0].id, &native, failure).await;
		}
		tokio::time::timeout(std::time::Duration::from_secs(if extra_objects>0 {180} else {30}), async {
			let mut inputs_changed=false;
			let mut dirty_written=false;
			let mut listed_at_change=None;
			let mut observer_driven=false;
			loop {
				worker.pending().await.expect("a source failure must be recorded per binding without blocking the other walks");
				let c = db.pool.get().await.unwrap();
				if independent_observer && !observer_driven {
					assert!(c.query_one("SELECT lease_until IS NULL FROM hydra.recovery_operation WHERE id=$1", &[&id]).await.unwrap().get::<_,bool>(0));
					let binding:Uuid=c.query_one("SELECT binding_id FROM hydra.recovery_binding_scan WHERE operation_id=$1 AND state='running'", &[&id]).await.unwrap().get(0);
					assert!(c.query_one("SELECT hydra.hydra_observation_allowed($1,$2)", &[&bucket,&binding]).await.unwrap().get::<_,bool>(0),"a durable running child must not depend on its coordinator's released lease");
					drop(c);
					let mut c=db.pool.get().await.unwrap();
					for decision_changed in [true,false] {
						let tx=c.transaction().await.unwrap();
						if decision_changed {tx.execute("UPDATE peer_state SET gate_revision=gate_revision+1 WHERE remote_site_id=$1", &[&db.secondary]).await.unwrap();}
						else {tx.execute("UPDATE hydra.recovery_operation SET phase='catchup' WHERE id=$1", &[&id]).await.unwrap();}
						assert!(!tx.query_one("SELECT hydra.hydra_observation_allowed($1,$2)", &[&bucket,&binding]).await.unwrap().get::<_,bool>(0),"stale decision or completed reconcile scope must still close the child");
						tx.rollback().await.unwrap();
					}
					drop(c);
					assert!(s3_hydra::objects::observation::pending(worker.objects.as_ref().unwrap()).await.expect("independent observer page"));
					observer_driven=true;
					continue;
				}
				let phase: String = c
					.query_one("SELECT phase FROM hydra.recovery_operation WHERE id=$1", &[&id])
					.await
					.unwrap()
					.get(0);
				// Source reconfiguration is normally guarded while its child is running.
				// Change it after that binding finishes, before the parent's final proof.
				if change_inputs && !inputs_changed && c.query_one("SELECT EXISTS(SELECT 1 FROM hydra.recovery_binding_scan WHERE operation_id=$1 AND bucket_id=$2 AND state='complete')", &[&id,&bucket]).await.unwrap().get::<_,bool>(0) {
					c.execute("UPDATE source_connection SET config_generation=18,applied_config_generation=18 WHERE id=$1", &[&sources[0].id]).await.unwrap();
					drop(c);
					worker.pending().await.expect("input change is a restart of this binding, not a failed rejoin");
					assert_eq!(db.pool.get().await.unwrap().query_one("SELECT config_generation FROM hydra.recovery_binding_scan WHERE operation_id=$1 AND bucket_id=$2", &[&id,&bucket]).await.unwrap().get::<_,i64>(0),18,"the obsolete generation must not leave the binding permanently stuck");
					inputs_changed=true;
					continue;
				}
				if dirty && !dirty_written && c.query_one("SELECT EXISTS(SELECT 1 FROM hydra.recovery_binding_scan WHERE operation_id=$1 AND bucket_id=$2 AND state='complete')", &[&id,&bucket]).await.unwrap().get::<_,bool>(0) {
					listed_at_change=Some(c.query_one("SELECT objects_listed FROM observation_checkpoint WHERE source_id=$1", &[&sources[0].id]).await.unwrap().get::<_,i64>(0));
					c.execute("UPDATE object_head SET catalog_generation=catalog_generation+1 WHERE bucket_id=$1 AND key_bytes=$2", &[&bucket,&key.as_bytes()]).await.unwrap();
					assert_eq!(c.query_one("SELECT count(*) FROM hydra.recovery_key_delta WHERE operation_id=$1 AND key_bytes=$2 AND NOT accounted", &[&id,&key.as_bytes()]).await.expect("late catalogue writes need a durable per-Key obligation").get::<_,i64>(0),1);
					dirty_written=true;
				}
				if outage && c.query_one("SELECT EXISTS(SELECT 1 FROM hydra.recovery_binding_scan WHERE operation_id=$1 AND bucket_id=$2 AND state='complete') AND EXISTS(SELECT 1 FROM hydra.recovery_binding_scan WHERE operation_id=$1 AND safe_error IS NOT NULL)", &[&id,&bucket]).await.unwrap().get::<_,bool>(0) {
					assert_eq!(phase,"reconcile","an inaccessible source cannot count as a complete native walk");
					break;
				}
				if phase != "reconcile" {
					assert_eq!(phase, "catchup");
					if dirty {
						assert!(dirty_written);
						assert_eq!(Some(c.query_one("SELECT objects_listed FROM observation_checkpoint WHERE source_id=$1", &[&sources[0].id]).await.unwrap().get::<_,i64>(0)),listed_at_change,"accounting a known local delta must not restart LIST");
						assert!(!c.query_one("SELECT EXISTS(SELECT 1 FROM hydra.recovery_key_delta WHERE operation_id=$1 AND NOT accounted)", &[&id]).await.unwrap().get::<_,bool>(0));
					}
					break;
				}
			}
		})
		.await
		.unwrap();
		let c = db.pool.get().await.unwrap();
		assert_eq!(
			c.query_one(
				"SELECT count(*) FROM object_head WHERE bucket_id=$1 AND key_bytes=$2 AND state='live'",
				&[&bucket, &key.as_bytes()]
			)
			.await
			.unwrap()
			.get::<_, i64>(0),
			if observe { 1 } else { 0 },
			"ON accepts an external object; OFF preserves unknown keys without importing"
		);
		assert!(
			c.query_one("SELECT objects_listed FROM observation_checkpoint WHERE source_id=$1", &[&sources[0].id])
				.await
				.unwrap()
				.get::<_, i64>(0)
				>= if versioned { 4 } else { 1+extra_objects as i64 },
			"full reconciliation includes native enumeration even with observation OFF"
		);
		if extra_objects>0 {
			assert_eq!(c.query_one("SELECT count(*) FROM object_head WHERE bucket_id=$1", &[&bucket]).await.unwrap().get::<_,i64>(0),0,"OFF walk is not a full import");
			let listed:i64=c.query_one("SELECT objects_listed FROM observation_checkpoint WHERE source_id=$1", &[&sources[0].id]).await.unwrap().get(0);
			println!("P13_SCALE_NATIVE {}",serde_json::json!({"objects":extra_objects+1,"objectsListed":listed,"activeCatalogObjects":0,"pageLimit":1000,"walk":"native MinIO; observation OFF"}));
		}
		if versioned && observe {
			assert_eq!(
				c.query_one("SELECT count(*) FROM object_version WHERE bucket_id=$1 AND removed_at IS NULL", &[&bucket])
					.await
					.unwrap()
					.get::<_, i64>(0),
				4,
				"equal payload native versions must remain distinct; markers are versions too"
			);
			assert_eq!(
				c.query_one(
					"SELECT state FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
					&[&bucket, &b"marker.jpg".as_slice()]
				)
				.await
				.unwrap()
				.get::<_, String>(0),
				"deleted"
			);
		}
		assert!(
			!c.query_one(
				"SELECT COALESCE(bool_or(hydra.hydra_observation_allowed(bucket_id,id)),false) FROM bucket_source WHERE bucket_id=$1",
				&[&bucket]
			)
			.await
			.unwrap()
			.get::<_, bool>(0),
			"releasing the parent lease must not enable unrelated background work"
		);
		let raw = native.client.get_object().bucket(&physical).key(key).send().await.unwrap();
		assert_eq!(raw.body.collect().await.unwrap().into_bytes().as_ref(), b"owned p13 photo bytes");
		assert_eq!(
			c.query_one("SELECT mode FROM peer_state WHERE remote_site_id=$1", &[&db.secondary])
				.await
				.unwrap()
				.get::<_, String>(0),
			"manual_rejoin_required",
			"native traversal is not the final checkpoint ACK"
		);
	})
	.catch_unwind()
	.await;
	if failure.is_some() {
		assert_eq!(super::fixture_control::control("fault/clear", json!({"route":"A"})).await, 200);
	}
	let removed = if versioned {
		let list = native.client.list_object_versions().bucket(&physical).send().await.unwrap();
		let mut ok = true;
		for (key, version) in list
			.versions()
			.iter()
			.map(|v| (v.key().unwrap(), v.version_id().unwrap()))
			.chain(list.delete_markers().iter().map(|v| (v.key().unwrap(), v.version_id().unwrap())))
		{
			ok &= native
				.client
				.delete_object()
				.bucket(&physical)
				.key(key)
				.version_id(version)
				.send()
				.await
				.is_ok();
		}
		ok
	} else {
		let mut ok = true;
		loop {
			let page = native.client.list_objects_v2().bucket(&physical).max_keys(1000).send().await.unwrap();
			if page.contents().is_empty() {
				break;
			}
			let objects = page
				.contents()
				.iter()
				.map(|v| aws_sdk_s3::types::ObjectIdentifier::builder().key(v.key().unwrap()).build().unwrap())
				.collect();
			let r = native
				.client
				.delete_objects()
				.bucket(&physical)
				.delete(aws_sdk_s3::types::Delete::builder().set_objects(Some(objects)).build().unwrap())
				.send()
				.await;
			ok &= r.as_ref().is_ok_and(|v| v.errors().is_empty());
			if !ok {
				break;
			}
		}
		ok
	};
	let cleaned = native.client.delete_bucket().bucket(&physical).send().await.is_ok();
	assert!(removed && cleaned, "owned local native fixture cleanup failed");
	if let Err(panic) = result {
		std::panic::resume_unwind(panic)
	}
}
