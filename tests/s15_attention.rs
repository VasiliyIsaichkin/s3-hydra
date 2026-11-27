#![deny(unsafe_code)]

#[path = "s14/harness.rs"]
mod harness;
#[path = "s11/support.rs"]
#[allow(dead_code)]
mod support;

use harness::{App, Login};
use serde_json::{Value, json};
use std::time::Duration;
use support::Database;
use uuid::Uuid;

#[tokio::test]
async fn p15_attention_filters_current_metadata_before_limiting() {
	let db = Database::fresh(true).await;
	let app = App::new(&db, json!({})).await;
	let reader = Login::new(&db, false).await;
	let admin = Login::new(&db, true).await;
	let path = "/overview/attention";
	assert_eq!(app.request("GET", path, None, &[], Value::Null).await.status, 401);
	assert_eq!(app.request("POST", path, Some(&admin), &[], Value::Null).await.status, 404);
	let native = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let endpoint = format!("https://{}", native.local_addr().unwrap());
	let client = db.pool.get().await.unwrap();
	let [secret, material, profile] = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
	client
		.execute(
			"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext)
		 VALUES($1,'provider_key',$2,'credential_aead_v1',$3,$4,$5)",
			&[&secret, &material, &db.keyring.active, &vec![0u8; 12], &vec![0u8; 32]],
		)
		.await
		.unwrap();
	client
		.execute(
			"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind) VALUES($1,'p15-private-key-canary',$2,'provider')",
			&[&material, &secret],
		)
		.await
		.unwrap();
	client
		.execute(
			"INSERT INTO backend_credential(profile_id,key_material_id,label,generation) VALUES($1,$2,'fixture',5)",
			&[&profile, &material],
		)
		.await
		.unwrap();
	let [first, old_config, old_credential, affected] = [1, 2, 3, 4].map(Uuid::from_u128);
	client
		.execute(
			"INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,label,config_generation)
		 VALUES($1,$5,$5,'first','loopback','path',$6,'Healthy',4),
		       ($2,$5,$5,'two','loopback','path',$6,'Old configuration',4),
		       ($3,$5,$5,'three','loopback','path',$6,'Old credential',4),
		       ($4,$5,$5,'four','loopback','path',$6,'Slow source',4)",
			&[&first, &old_config, &old_credential, &affected, &endpoint, &profile],
		)
		.await
		.unwrap();
	client
		.execute(
			"INSERT INTO source_backpressure(source_id,config_generation,credential_generation,strikes,max_parallel,spacing_ms,
		            retry_at,next_dispatch_at,last_status,last_error_code)
		 VALUES($1,4,5,1,1,1,clock_timestamp()+interval '1 minute',clock_timestamp(),200,'SlowDown'),
		       ($2,3,5,1,1,1,clock_timestamp()+interval '1 minute',clock_timestamp(),429,'SlowDown'),
		       ($3,4,4,1,1,1,clock_timestamp()+interval '1 minute',clock_timestamp(),429,'SlowDown')",
			&[&affected, &old_config, &old_credential],
		)
		.await
		.unwrap();
	client
		.execute(
			"UPDATE peer_state SET mode='manual_rejoin_required',gate_reason='p15-private-cause-canary',last_seen=clock_timestamp()
		 WHERE remote_site_id=$1",
			&[&db.secondary],
		)
		.await
		.unwrap();
	client
		.execute(
			"INSERT INTO source_operation(id,source_id,kind,state,created_at)
		 SELECT gen_random_uuid(),$1,CASE WHEN n%2=0 THEN 'source_diagnostics' ELSE 'source_update' END,'blocked',clock_timestamp()-interval '5 minutes'
		 FROM generate_series(1,30) n",
			&[&affected],
		)
		.await
		.unwrap();
	client
		.execute(
			"INSERT INTO source_operation(id,source_id,kind,state,report) VALUES($1,$2,'source_diagnostics','succeeded','{\"cleanup\":\"clean\"}')",
			&[&Uuid::new_v4(), &affected],
		)
		.await
		.unwrap();
	let stale_run = Uuid::new_v4();
	client
		.execute(
			"INSERT INTO source_operation(id,source_id,kind,state) VALUES($1,$2,'source_diagnostics','blocked')",
			&[&stale_run, &old_config],
		)
		.await
		.unwrap();
	client
		.execute(
			"INSERT INTO probe_run(id,source_id,operation_id,generation,credential_generation,state,temporary_keys,upload_ids,version_ids,cleanup_status)
		 VALUES($1,$2,$3,3,5,'finished','{}','{}','{}','clean')",
			&[&Uuid::new_v4(), &old_config, &stale_run],
		)
		.await
		.unwrap();
	let retired = Uuid::new_v4();
	client
		.execute(
			"INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,deleted)
		 VALUES($1,$2,$2,'retired','loopback','path',$3,true)",
			&[&retired, &endpoint, &profile],
		)
		.await
		.unwrap();
	client
		.execute(
			"INSERT INTO source_operation(id,source_id,kind,state,created_at,updated_at)
		 VALUES(gen_random_uuid(),$1,'source_diagnostics','blocked',clock_timestamp(),clock_timestamp()),
		       (gen_random_uuid(),NULL,'bucket_policy_apply','failed',clock_timestamp()-interval '2 days',clock_timestamp()-interval '2 days')",
			&[&retired],
		)
		.await
		.unwrap();
	client
		.execute(
			"INSERT INTO credential_apply(id,credential_id,state,target_generation,created_at,updated_at)
		 VALUES(gen_random_uuid(),$1,'failed',5,clock_timestamp()-interval '2 days',clock_timestamp()-interval '2 days'),
		       (gen_random_uuid(),$1,'failed',4,clock_timestamp(),clock_timestamp())",
			&[&profile],
		)
		.await
		.unwrap();
	client
		.execute(
			"INSERT INTO hydra.recovery_operation(id,local_site,kind,phase,expected_generation,decision_generation,request_body,request_hash,created_at,updated_at)
		 VALUES(gen_random_uuid(),$1,'compaction','failed',1,1,'{}',$2,clock_timestamp()-interval '2 days',clock_timestamp()-interval '2 days')",
			&[&db.context.site, &vec![0u8; 32]],
		)
		.await
		.unwrap();
	let reply = app.request("GET", path, Some(&reader), &[], Value::Null).await;
	assert_eq!(reply.status, 200);
	assert_eq!(reply.headers["cache-control"], "no-store");
	let attention = reply.json().await;
	assert_eq!(attention["siteId"], db.context.site.to_string());
	assert!(attention["observedAt"].as_str().unwrap().ends_with('Z'));
	assert_eq!(attention["hasMore"], false);
	let items = attention["items"].as_array().unwrap();
	assert_eq!(items.len(), 2);
	assert_eq!(items[0]["resourceId"], db.secondary.to_string());
	assert_eq!(items[0]["severity"], "action_required");
	assert_eq!(items[0]["code"], "ManualRejoinRequired");
	assert_eq!(items[1]["resourceId"], affected.to_string());
	assert_eq!(items[1]["resourceType"], "source");
	assert_eq!(items[1]["label"], "Slow source");
	assert_eq!(items[1]["severity"], "degraded");
	assert_eq!(items[1]["code"], "SlowDown");
	assert!(items[1]["retryNotBefore"].as_str().unwrap() > attention["observedAt"].as_str().unwrap());
	assert!(!attention.to_string().contains("p15-private"));
	assert!(!attention.to_string().contains(&endpoint));
	assert_eq!(app.get(path, &admin).await["items"], attention["items"]);
	assert_eq!(app.get("/sources?pageSize=1", &reader).await["items"][0]["id"], first.to_string());
	assert!(tokio::time::timeout(Duration::from_millis(150), native.accept()).await.is_err());

	client
		.execute(
			"INSERT INTO source_operation(id,kind,state)
		 SELECT gen_random_uuid(),'source_diagnostics','blocked' FROM generate_series(1,25)",
			&[],
		)
		.await
		.unwrap();
	let limited = app.get(path, &reader).await;
	assert_eq!(limited["hasMore"], true);
	let items = limited["items"].as_array().unwrap();
	assert_eq!(items.len(), 24);
	assert!(items.iter().all(|item| item["severity"] == "action_required"));
	assert!(
		items
			.iter()
			.any(|item| item["code"] == "OperationBlocked" && item["label"] == "source_diagnostics")
	);
}

#[tokio::test]
async fn donor_journal_export_is_readable_and_publishes_progress() {
	let db = Database::fresh(true).await;
	let app = App::new(&db, json!({})).await;
	let reader = Login::new(&db, false).await;
	let before = app.snapshot(&reader).await;
	let mut stream = app.events(&reader, before["eventCursor"].as_str().unwrap()).await;
	assert_eq!(stream.status, 200);
	let id = Uuid::new_v4();
	let grant_id = Uuid::new_v4();
	db.pool
		.get()
		.await
		.unwrap()
		.execute(
			"INSERT INTO hydra.recovery_operation(id,local_site,remote_site,kind,phase,expected_generation,decision_generation,request_body,request_hash,progress)
		 VALUES($1,$2,$3,'journal_export','complete',1,1,'{\"peerRequest\":true}',$4,jsonb_build_object('grantId',$5::uuid))",
			&[&id, &db.context.site, &db.secondary, &vec![0u8; 32], &grant_id],
		)
		.await
		.unwrap();
	let detail = app.get(&format!("/operations/{id}"), &reader).await;
	assert_eq!(detail["kind"], "journal_export");
	assert_eq!(detail["state"], "succeeded");
	assert_eq!(detail["targets"], json!([{"resourceType":"site","resourceId":db.secondary}]));
	assert_eq!(app.snapshot(&reader).await["operations"]["items"], json!([detail]));
	let operation_id = id.to_string();
	let event = stream.event(|v| v["kind"] == "progress" && v["data"]["operationId"] == operation_id).await;
	assert_eq!(event["data"]["state"], "succeeded");
	assert_eq!(event["data"]["progress"]["phase"], "complete");
	assert!(!detail.to_string().contains(&grant_id.to_string()));
	assert!(!event.to_string().contains(&grant_id.to_string()));
}
