use super::{
	harness::{App, Login},
	support::Database,
};
use serde_json::{Value, json};
use uuid::Uuid;

async fn get(app: &App, path: &str, login: &Login) -> (u16, Value) {
	let reply = app.request("GET", path, Some(login), &[], Value::Null).await;
	(reply.status, reply.json().await)
}

#[tokio::test]
async fn p14_safe_operations_and_capability_pages() {
	let db = Database::fresh(true).await;
	let api = App::new(&db, json!({})).await;
	let token = Login::new(&db, false).await;
	let id = Uuid::new_v4();
	let pg = db.pool.get().await.unwrap();
	pg.execute(
		"INSERT INTO source_operation(id,kind,state,report) VALUES($1,'site_primary','succeeded',$2)",
		&[
			&id,
			&json!({"primarySiteId":db.context.site,"providerResponse":"p14-unsafe-native-canary","cleanup":"clean"}),
		],
	)
	.await
	.unwrap();
	let material = Uuid::new_v4();
	let secret = Uuid::new_v4();
	let credential = Uuid::new_v4();
	let source = Uuid::new_v4();
	let rotation = Uuid::new_v4();
	let recovery = Uuid::new_v4();
	pg.execute(
		"INSERT INTO encrypted_secret(id,purpose,owner_id,algorithm,key_id,nonce,ciphertext)
		 VALUES($1,'provider_key',$2,'credential_aead_v1',$3,$4,$5)",
		&[&secret, &material, &db.keyring.active, &vec![0u8; 12], &vec![0u8; 32]],
	)
	.await
	.unwrap();
	pg.execute(
		"INSERT INTO key_material(id,access_key_id,encrypted_secret_id,kind) VALUES($1,'p14-opaque-access-canary',$2,'provider')",
		&[&material, &secret],
	)
	.await
	.unwrap();
	pg.execute(
		"INSERT INTO backend_credential(profile_id,key_material_id,label) VALUES($1,$2,'provider fixture')",
		&[&credential, &material],
	)
	.await
	.unwrap();
	pg.execute(
		"INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style,credential_id,
		     applied_config_generation,applied_credential_generation,applied_connection)
		 VALUES($1,'https://localhost','https://localhost','example','loopback','path',$2,0,0,$3)",
		&[
			&source,
			&credential,
			&json!({"endpoint":"https://localhost","bucketName":"example","region":"loopback",
			"addressingStyle":"path","secretAccessKey":"p14-unsafe-native-canary"}),
		],
	)
	.await
	.unwrap();
	pg.execute(
		"INSERT INTO credential_apply(id,credential_id,state,target_generation) VALUES($1,$2,'pending',0)",
		&[&rotation, &credential],
	)
	.await
	.unwrap();
	pg.execute(
		"INSERT INTO credential_apply_target(apply_id,source_id,config_generation) VALUES($1,$2,0)",
		&[&rotation, &source],
	)
	.await
	.unwrap();
	pg.execute(
		"INSERT INTO hydra.recovery_operation(id,local_site,kind,expected_generation,decision_generation,request_body,request_hash,progress)
		 VALUES($1,$2,'compaction',1,1,'{}',$3,$4)",
		&[
			&recovery,
			&db.context.site,
			&vec![0u8; 32],
			&json!({"completedCount":"5","raw":"p14-unsafe-native-canary"}),
		],
	)
	.await
	.unwrap();
	pg.execute(
		"INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,
		     state,evidence_level,verified_at,probe_version,reason)
		 VALUES($1,0,0,'PutGetHead','basic','supported','functional_positive',clock_timestamp(),'fixture','p14-unsafe-native-canary'),
		       ($1,0,1,'DeleteObject','basic','unsupported','functional_positive',clock_timestamp(),'staged','p14-unsafe-native-canary')",
		&[&source],
	)
	.await
	.unwrap();
	pg.execute(
		"INSERT INTO source_backpressure(source_id,config_generation,credential_generation,strikes,max_parallel,spacing_ms,
		     retry_at,next_dispatch_at,last_status,last_error_code)
		 VALUES($1,0,0,1,1,1,clock_timestamp()+interval '1 minute',clock_timestamp(),200,'SlowDown')",
		&[&source],
	)
	.await
	.unwrap();
	let (code, page) = get(&api, "/operations", &token).await;
	assert_eq!(code, 200, "{page}");
	let operations = page["items"].as_array().unwrap();
	assert_eq!(operations.len(), 3);
	assert!(!page.to_string().contains("p14-unsafe-native-canary") && !page.to_string().contains(&credential.to_string()));
	for id in [id, rotation, recovery] {
		let listed = operations.iter().find(|v| v["id"] == id.to_string()).unwrap();
		assert_eq!(get(&api, &format!("/operations/{id}"), &token).await, (200, listed.clone()));
	}
	let rotation = operations.iter().find(|v| v["kind"] == "credential_update").unwrap();
	assert_eq!(rotation["targets"], json!([{"resourceType":"source","resourceId":source}]));
	assert_eq!(
		operations.iter().find(|v| v["kind"] == "compaction").unwrap()["progress"]["completedCount"],
		"5"
	);
	let (code, cap) = get(&api, "/capabilities", &token).await;
	assert_eq!(code, 200, "{cap}");
	assert_eq!(cap["items"][0]["supportedCount"], "1");
	assert_eq!(cap["items"][0]["unsupportedCount"], "0");
	let (code, detail) = get(&api, &format!("/sources/{source}/capabilities"), &token).await;
	assert_eq!(code, 200, "{detail}");
	assert!(!detail.to_string().contains("p14-unsafe-native-canary"));
	assert_eq!(detail["evidence"].as_array().unwrap().len(), 4);
	let (code, dto) = get(&api, &format!("/sources/{source}"), &token).await;
	assert_eq!(code, 200, "{dto}");
	assert_eq!(dto["backpressure"]["mode"], "limited");
	assert_eq!(dto["backpressure"]["lastHttpStatus"], 200);
	assert_eq!(dto["backpressure"]["lastErrorCode"], "SlowDown");
	assert!(dto["backpressure"]["retryNotBefore"].is_string());
	assert!(!dto.to_string().contains("p14-unsafe-native-canary") && !dto.to_string().contains("p14-opaque-access-canary"));
	let bucket = Uuid::new_v4();
	let live = Uuid::new_v4();
	pg.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'p14-binding-view')", &[&bucket])
		.await
		.unwrap();
	pg.execute(
		"INSERT INTO bucket_source(id,bucket_id,source_id,applied_state,read_priority,observe_external,desired_enabled,configuration_blocked)
		 VALUES ($1,$3,$4,'active',0,false,true,false), ($2,$3,$4,'blocked',NULL,true,false,true)",
		&[&live, &Uuid::new_v4(), &bucket, &source],
	)
	.await
	.unwrap();
	let path = format!("/buckets/{bucket}/sources");
	let (code, bindings) = get(&api, &path, &token).await;
	assert_eq!(code, 200, "{bindings}");
	assert_eq!(bindings["items"].as_array().unwrap().len(), 1);
	let effective = &bindings["items"][0];
	assert_eq!(effective["state"], "active");
	assert!(!effective.as_object().unwrap().contains_key("observer"));
	assert_eq!(get(&api, &format!("{path}/{source}"), &token).await, (200, effective.clone()));
	pg.execute("DELETE FROM bucket_source WHERE id=$1", &[&live]).await.unwrap();
	let (code, bindings) = get(&api, &path, &token).await;
	assert_eq!(code, 200, "{bindings}");
	assert_eq!(bindings["items"][0]["state"], "blocked");
	assert!(bindings["items"][0]["reason"].is_string());
	assert_eq!(get(&api, "/audit", &token).await.0, 403);
	let (code, status) = get(&api, "/status", &token).await;
	assert_eq!(code, 200, "{status}");
	assert_eq!(status["readiness"], "degraded");
	let admin = Login::new(&db, true).await;
	let historic = Uuid::new_v4();
	pg.execute(
		"INSERT INTO audit_event(id,actor_kind,action,resource_refs,result,reason)
		 VALUES($1,'system','recovery.completed','{}','success','p14-unsafe-native-canary')",
		&[&historic],
	)
	.await
	.unwrap();
	let request = Uuid::new_v4();
	pg.execute(
		"INSERT INTO hydra.management_command_outcome(operation_id,actor_id,request_id) VALUES($1,$2,$3)",
		&[&recovery, &Uuid::new_v4(), &request],
	)
	.await
	.unwrap();
	let (code, audit) = get(&api, "/audit?pageSize=1", &admin).await;
	assert_eq!(code, 200, "{audit}");
	let audit_cursor = audit["nextCursor"].as_str().unwrap();
	pg.execute("SELECT hydra.management_command_terminal($1,'complete')", &[&recovery])
		.await
		.unwrap();
	assert_eq!(get(&api, &format!("/audit?cursor={audit_cursor}"), &admin).await.0, 409);
	let (code, audit) = get(&api, "/audit", &admin).await;
	assert_eq!(code, 200, "{audit}");
	let rows = audit["items"].as_array().unwrap();
	assert!(
		!rows
			.iter()
			.find(|r| r["id"] == historic.to_string())
			.unwrap()
			.as_object()
			.unwrap()
			.contains_key("requestId")
	);
	assert_eq!(
		rows.iter().find(|r| r["action"] == "operation_result").unwrap()["requestId"],
		request.to_string()
	);
	assert!(!audit.to_string().contains("p14-unsafe-native-canary"));
}

#[tokio::test]
async fn p14_collection_cursor_survives_telemetry_and_denies_other_scopes() {
	let db = Database::fresh(true).await;
	let api = App::new(&db, json!({})).await;
	let token = Login::new(&db, true).await;
	let other = Login::new(&db, true).await;
	let (code, page) = get(&api, "/sites?pageSize=1", &token).await;
	assert_eq!(code, 200, "{page}");
	let cursor = page["nextCursor"].as_str().unwrap();
	let next_path = format!("/sites?pageSize=1&cursor={cursor}");
	assert_eq!(get(&api, &next_path, &other).await.0, 409);
	assert_eq!(get(&api, &format!("/sources?cursor={cursor}"), &token).await.0, 409);
	let pg = db.pool.get().await.unwrap();
	pg.execute("UPDATE peer_state SET last_seen=clock_timestamp()", &[]).await.unwrap();
	let (code, next) = get(&api, &next_path, &token).await;
	assert_eq!(code, 200, "{next}");
	assert_ne!(page["items"][0]["id"], next["items"][0]["id"]);
	assert_eq!(page["collectionRevision"], next["collectionRevision"]);
	pg.execute(
		"UPDATE primary_assignment SET site_id=$1,clock=ROW(1::bigint,0::bigint,$2,$3)::action_clock WHERE singleton",
		&[&db.secondary, &db.context.site, &Uuid::new_v4()],
	)
	.await
	.unwrap();
	assert_eq!(get(&api, &next_path, &token).await.0, 409);
	let (code, page) = get(&api, "/sites?pageSize=1", &token).await;
	assert_eq!(code, 200, "{page}");
	let next_path = format!("/sites?pageSize=1&cursor={}", page["nextCursor"].as_str().unwrap());
	pg.execute("INSERT INTO site_metadata(id,name) VALUES($1,'registered fixture')", &[&Uuid::new_v4()])
		.await
		.unwrap();
	assert_eq!(get(&api, &next_path, &token).await.0, 409);

	let preview = Uuid::new_v4();
	let bucket = Uuid::new_v4();
	pg.execute(
		"INSERT INTO hydra.recovery_operation(id,local_site,kind,expected_generation,decision_generation,request_body,request_hash)
		 VALUES($1,$2,'s3_preview',1,1,'{}',$3)",
		&[&preview, &db.context.site, &vec![0u8; 32]],
	)
	.await
	.unwrap();
	pg.execute(
		"INSERT INTO hydra.s3_recovery_preview(id,generation,state) VALUES($1,1,'conflicts')",
		&[&preview],
	)
	.await
	.unwrap();
	pg.execute(
		"INSERT INTO hydra.s3_recovery_choice(preview_id,bucket_id,key_bytes) VALUES($1,$2,$3),($1,$2,$4)",
		&[&preview, &bucket, &vec![b'a'; 1024], &vec![b'b'; 1024]],
	)
	.await
	.unwrap();
	let conflicts = format!("/recovery/s3/previews/{preview}/conflicts?pageSize=1");
	let (code, first) = get(&api, &conflicts, &token).await;
	assert_eq!(code, 200, "{first}");
	let cursor = first["nextCursor"].as_str().unwrap();
	assert!(cursor.len() <= 2048);
	let more = format!("{conflicts}&cursor={cursor}");
	assert_eq!(get(&api, &more, &other).await.0, 409);
	let (code, second) = get(&api, &more, &token).await;
	assert_eq!(code, 200, "{second}");
	assert_eq!(first["items"][0]["keyDisplay"], "a".repeat(1024));
	assert_eq!(second["items"][0]["keyDisplay"], "b".repeat(1024));
	assert!(second["nextCursor"].is_null());
}
