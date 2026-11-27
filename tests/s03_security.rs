#[path = "s03/support.rs"]
mod support;
use s3_hydra::management::keys;
use serde_json::{Value, json};
use support::*;
use uuid::Uuid;
#[tokio::test]
async fn swapped_whole_secret_references_fail_reveal_and_authorize() {
	let fixture = Fixture::new().await;
	let admin = fixture.login().await;
	let bucket = fixture.bucket().await;
	let grants = json!([{"bucketId":bucket,"mode":"simple","access":"read_write"}]);
	let principal = fixture
		.call("POST", "/principals", json!({"name":"swap","grants":grants}), &admin, None, None)
		.await;
	assert_eq!(principal.status, 201);
	let mut keys = Vec::new();
	for name in ["A", "B"] {
		let reply = fixture
			.call(
				"POST",
				"/keys",
				json!({"name":name,"principalId":principal.body["id"],"grants":grants}),
				&admin,
				None,
				None,
			)
			.await;
		assert_eq!(reply.status, 201);
		keys.push(reply.body);
	}
	let db = fixture.state.pool.get().await.unwrap();
	let ids: Vec<Uuid> = keys.iter().map(|k| Uuid::parse_str(k["key"]["id"].as_str().unwrap()).unwrap()).collect();
	let mut refs = Vec::new();
	for id in &ids {
		refs.push(
			db.query_one("SELECT encrypted_secret_id FROM key_material WHERE id=$1", &[id])
				.await
				.unwrap()
				.get::<_, Uuid>(0),
		);
	}
	// Swap entire valid envelopes, preserving every authenticated envelope byte.
	for i in 0..2 {
		db.execute("UPDATE key_material SET encrypted_secret_id=$2 WHERE id=$1", &[&ids[i], &refs[1 - i]])
			.await
			.unwrap();
	}
	for i in 0..2 {
		let reveal = fixture
			.call(
				"POST",
				&format!("/keys/{}/reveal", ids[i]),
				json!({"reason":"whole-reference-swap"}),
				&admin,
				keys[i]["key"]["revision"].as_str(),
				None,
			)
			.await;
		assert_eq!(reveal.status, 503, "a valid foreign envelope must not decrypt");
		for key in &keys {
			assert!(!reveal.raw.contains(key["sensitive"]["secretAccessKey"].as_str().unwrap()));
		}
		assert!(
			keys::authorize(&fixture.state, keys[i]["key"]["accessKeyId"].as_str().unwrap(), bucket, "get_object")
				.await
				.is_err()
		);
	}
	for i in 0..2 {
		db.execute("UPDATE key_material SET encrypted_secret_id=$2 WHERE id=$1", &[&ids[i], &refs[i]])
			.await
			.unwrap();
		assert!(
			keys::authorize(&fixture.state, keys[i]["key"]["accessKeyId"].as_str().unwrap(), bucket, "get_object")
				.await
				.is_ok()
		);
	}
	fixture.stop().await;
}
#[tokio::test]
async fn key_lifecycle_grant_intersection_audit_and_rotation_real_pg() {
	let fixture = Fixture::new().await;
	let admin = fixture.login().await;
	let bucket = fixture.bucket().await;
	let principal = fixture
		.call(
			"POST",
			"/principals",
			json!({"name":"test","grants":[{"bucketId":bucket,"mode":"simple","access":"read_only"}]}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(principal.status, 201);
	let principal_id = principal.body["id"].as_str().unwrap();
	let body = json!({"name":"test-key","principalId":principal_id,"grants":[{"bucketId":bucket,"mode":"simple","access":"read_write"}]});
	let idem = Uuid::new_v4().to_string();
	let created = fixture.call("POST", "/keys", body.clone(), &admin, None, Some(&idem)).await;
	assert_eq!(created.status, 201);
	let key = created.body["key"].clone();
	let key_id = key["id"].as_str().unwrap();
	let path = format!("/keys/{key_id}");
	let secret = created.body["sensitive"]["secretAccessKey"].as_str().unwrap();
	let access = key["accessKeyId"].as_str().unwrap();
	fixture
		.expect(
			"PATCH",
			&format!("{path}/unknown"),
			json!({"name":"must-not-change"}),
			&admin,
			key["revision"].as_str(),
			404,
		)
		.await;
	// Simulated lost response: retry the same command, no second material, no secret.
	let replay = fixture.call("POST", "/keys", body, &admin, None, Some(&idem)).await;
	assert_eq!(replay.status, 200);
	assert_eq!(replay.body["id"], key["id"]);
	assert!(!replay.raw.contains(secret));
	let conflict = fixture
		.call(
			"POST",
			"/keys",
			json!({"name":"different","principalId":principal_id,"grants":[]}),
			&admin,
			None,
			Some(&idem),
		)
		.await;
	assert_eq!(conflict.status, 409);
	assert!(keys::authorize(&fixture.state, access, bucket, "get_object").await.is_ok());
	assert!(keys::authorize(&fixture.state, access, bucket, "put_object").await.is_err());
	assert!(keys::authorize(&fixture.state, "unknown-provider", bucket, "get_object").await.is_err());
	assert!(keys::authorize(&fixture.state, access, Uuid::new_v4(), "get_object").await.is_err());
	let duplicate = fixture
		.call(
			"POST",
			"/credentials",
			json!({"name":"collision","keyPair":{"accessKeyId":access,"secretAccessKey":"synthetic-provider-secret"}}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(duplicate.status, 409);
	let reveal_path = format!("{path}/reveal");
	let revision = key["revision"].as_str().unwrap();
	let first = fixture.call("POST", &reveal_path, json!({"reason":"test"}), &admin, Some(revision), None).await;
	assert_eq!(first.status, 200);
	assert!(first.body["secretAccessKey"] == secret);
	let owner = fixture.owner.get().await.unwrap();
	owner.batch_execute("REVOKE INSERT ON audit_event FROM hydra_runtime").await.unwrap();
	let denied = fixture
		.call("POST", &reveal_path, json!({"reason":"audit-failure"}), &admin, Some(revision), None)
		.await;
	owner.batch_execute("GRANT INSERT ON audit_event TO hydra_runtime").await.unwrap();
	assert_eq!(denied.status, 503);
	assert!(!denied.raw.contains(secret));
	let runtime = fixture.state.pool.get().await.unwrap();
	let id = Uuid::parse_str(key_id).unwrap();
	let row = runtime
		.query_one(
			"SELECT s.id,s.ciphertext,s.nonce,s.key_id,s.owner_id FROM encrypted_secret s JOIN key_material k ON k.encrypted_secret_id=s.id WHERE k.id=$1",
			&[&id],
		)
		.await
		.unwrap();
	let secret_id: Uuid = row.get(0);
	let cipher: Vec<u8> = row.get(1);
	let old_owner: Uuid = row.get(4);
	assert!(!cipher.windows(secret.len()).any(|w| w == secret.as_bytes()));
	runtime
		.execute("UPDATE encrypted_secret SET owner_id=$2 WHERE id=$1", &[&secret_id, &Uuid::new_v4()])
		.await
		.unwrap();
	let tamper = fixture.call("POST", &reveal_path, json!({"reason":"AAD"}), &admin, Some(revision), None).await;
	runtime
		.execute("UPDATE encrypted_secret SET owner_id=$2 WHERE id=$1", &[&secret_id, &old_owner])
		.await
		.unwrap();
	assert_eq!(tamper.status, 503);
	assert!(!tamper.raw.contains(secret));
	let mut corrupt = cipher.clone();
	corrupt[0] ^= 1;
	runtime
		.execute("UPDATE encrypted_secret SET ciphertext=$2 WHERE id=$1", &[&secret_id, &corrupt])
		.await
		.unwrap();
	let tamper = fixture
		.call("POST", &reveal_path, json!({"reason":"ciphertext"}), &admin, Some(revision), None)
		.await;
	runtime
		.execute("UPDATE encrypted_secret SET ciphertext=$2 WHERE id=$1", &[&secret_id, &cipher])
		.await
		.unwrap();
	assert_eq!(tamper.status, 503);
	let rotated = fixture.rotated(true, false).await;
	assert!(keys::rewrap_batch(&rotated).await.unwrap() > 0);
	assert!(keys::authorize(&rotated, access, bucket, "get_object").await.is_ok());
	let new_only = fixture.rotated(false, false).await;
	assert!(keys::authorize(&new_only, access, bucket, "get_object").await.is_ok());
	let wrong = fixture.rotated(false, true).await;
	assert!(keys::authorize(&wrong, access, bucket, "get_object").await.is_err());
	assert!(keys::authorize(&fixture.state, access, bucket, "get_object").await.is_err());
	// Restore via old+new ring with old active for subsequent HTTP assertions.
	let restore = fixture.restore_ring().await;
	keys::rewrap_batch(&restore).await.unwrap();
	let patched = fixture.call("PATCH", &path, json!({"grants":[]}), &admin, Some(revision), None).await;
	assert_eq!(patched.status, 200);
	assert!(keys::authorize(&fixture.state, access, bucket, "get_object").await.is_err());
	let patched = fixture
		.call(
			"PATCH",
			&path,
			json!({"grants":[{"bucketId":bucket,"mode":"advanced","operations":["head_object"]}],"expiresAt":"2000-01-01T00:00:00Z"}),
			&admin,
			patched.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(patched.status, 200);
	assert!(keys::authorize(&fixture.state, access, bucket, "head_object").await.is_err());
	let patched = fixture
		.call("PATCH", &path, json!({"expiresAt":null}), &admin, patched.body["revision"].as_str(), None)
		.await;
	assert_eq!(patched.status, 200);
	assert!(keys::authorize(&fixture.state, access, bucket, "head_object").await.is_ok());
	assert!(keys::authorize(&fixture.state, access, bucket, "get_object").await.is_err());
	let revoked = fixture.call("DELETE", &path, json!({}), &admin, patched.body["revision"].as_str(), None).await;
	assert_eq!(revoked.status, 204);
	assert!(keys::authorize(&fixture.state, access, bucket, "head_object").await.is_err());
	let provider_access = format!("provider-{}", Uuid::new_v4());
	let provider = fixture
		.call(
			"POST",
			"/credentials",
			json!({"name":"provider","keyPair":{"accessKeyId":provider_access,"secretAccessKey":"synthetic-provider-secret"},"clientPrincipalId":principal_id}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(provider.status, 201);
	let settings = fixture.call("GET", "/settings", Value::Null, &admin, None, None).await;
	fixture
		.expect(
			"PATCH",
			"/settings",
			json!({"clientAuthMode":"own_only"}),
			&admin,
			settings.body["revision"].as_str(),
			200,
		)
		.await;
	assert!(keys::authorize(&fixture.state, &provider_access, bucket, "get_object").await.is_err());
	let settings = fixture.call("GET", "/settings", Value::Null, &admin, None, None).await;
	fixture
		.expect(
			"PATCH",
			"/settings",
			json!({"clientAuthMode":"both"}),
			&admin,
			settings.body["revision"].as_str(),
			200,
		)
		.await;
	assert!(keys::authorize(&fixture.state, &provider_access, bucket, "get_object").await.is_ok());
	assert!(keys::authorize(&fixture.state, &provider_access, bucket, "put_object").await.is_err());
	let active_own = fixture
		.call(
			"POST",
			"/keys",
			json!({"name":"mode-control","principalId":principal_id,"grants":[{"bucketId":bucket,"mode":"simple","access":"read_only"}]}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(active_own.status, 201);
	let active_access = active_own.body["key"]["accessKeyId"].as_str().unwrap();
	assert!(keys::authorize(&fixture.state, active_access, bucket, "get_object").await.is_ok());
	let settings = fixture.call("GET", "/settings", Value::Null, &admin, None, None).await;
	fixture
		.expect(
			"PATCH",
			"/settings",
			json!({"clientAuthMode":"provider_only"}),
			&admin,
			settings.body["revision"].as_str(),
			200,
		)
		.await;
	assert!(keys::authorize(&fixture.state, active_access, bucket, "get_object").await.is_err());
	assert!(keys::authorize(&fixture.state, &provider_access, bucket, "get_object").await.is_ok());
	let backend_access = format!("backend-{}", Uuid::new_v4());
	fixture
		.expect(
			"POST",
			"/credentials",
			json!({"name":"backend-only","keyPair":{"accessKeyId":backend_access,"secretAccessKey":"synthetic-backend-only"}}),
			&admin,
			None,
			201,
		)
		.await;
	assert!(keys::authorize(&fixture.state, &backend_access, bucket, "get_object").await.is_err());
	let provider_path = format!("/credentials/{}", provider.body["id"].as_str().unwrap());
	fixture
		.expect("DELETE", &provider_path, json!({}), &admin, provider.body["revision"].as_str(), 204)
		.await;
	assert!(keys::authorize(&fixture.state, &provider_access, bucket, "get_object").await.is_err());
	// Secrets never enter stored idempotency/audit snapshots.
	let records:String=runtime.query_one("SELECT COALESCE((SELECT string_agg(row_to_json(i)::text,'') FROM management_idempotency i),'')||COALESCE((SELECT string_agg(row_to_json(a)::text,'') FROM audit_event a),'')",&[]).await.unwrap().get(0);
	assert!(!records.contains(secret));
	assert!(!records.contains("synthetic-provider-secret"));
	fixture.stop().await;
}

#[tokio::test]
async fn session_expiry_password_revocation_roles_and_shared_ip_limits() {
	let fixture = Fixture::new().await;
	let admin = fixture.login().await;
	let name = Uuid::new_v4().to_string();
	let user = fixture
		.call(
			"POST",
			"/users",
			json!({"login":name,"displayName":"reader","role":"read_only","password":"synthetic-reader-test-password"}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(user.status, 201);
	let reader = fixture.login_as(&name, "synthetic-reader-test-password").await;
	let id = user.body["id"].as_str().unwrap();
	let path = format!("/users/{id}");
	fixture.expect("GET", &path, Value::Null, &reader, None, 403).await;
	fixture
		.expect(
			"POST",
			&format!("{path}/password"),
			json!({"newPassword":"synthetic-reset-password"}),
			&admin,
			user.body["revision"].as_str(),
			204,
		)
		.await;
	fixture.expect("GET", "/auth/session", Value::Null, &reader, None, 401).await;
	let reader = fixture.login_as(&name, "synthetic-reset-password").await;
	let db = fixture.state.pool.get().await.unwrap();
	let id = Uuid::parse_str(id).unwrap();
	db.execute(
		"UPDATE ui_session SET expires_at=clock_timestamp()-interval '1 second' WHERE user_id=$1",
		&[&id],
	)
	.await
	.unwrap();
	drop(db);
	fixture.expect("GET", "/auth/session", Value::Null, &reader, None, 401).await;
	let session = fixture.call("GET", "/auth/session", Value::Null, &admin, None, None).await;
	let revision = session.body["user"]["revision"].as_str().unwrap();
	fixture
		.expect(
			"POST",
			"/auth/password",
			json!({"oldPassword":"wrong","newPassword":"synthetic-new-password"}),
			&admin,
			Some(revision),
			401,
		)
		.await;
	fixture
		.expect(
			"POST",
			"/auth/password",
			json!({"oldPassword":"synthetic-s03-password-canary","newPassword":"synthetic-new-password"}),
			&admin,
			Some(revision),
			204,
		)
		.await;
	fixture.expect("GET", "/auth/session", Value::Null, &admin, None, 401).await;
	fixture.state.pool.get().await.unwrap().execute("DELETE FROM login_attempt", &[]).await.unwrap();
	let anonymous = Session {
		cookie: String::new(),
		csrf: String::new(),
	};
	for i in 0..20 {
		fixture
			.expect(
				"POST",
				"/auth/login",
				json!({"login":format!("unknown-{i}"),"password":"wrong"}),
				&anonymous,
				None,
				401,
			)
			.await;
	}
	fixture
		.expect(
			"POST",
			"/auth/login",
			json!({"login":"another-unknown","password":"wrong"}),
			&anonymous,
			None,
			429,
		)
		.await;
	fixture.state.pool.get().await.unwrap().execute("DELETE FROM login_attempt", &[]).await.unwrap();
	fixture.stop().await;
}
