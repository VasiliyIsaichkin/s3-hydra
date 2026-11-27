use crate::{
	peer_api::{Request, call},
	scenario::Harness,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
async fn t10_work_06_shared_security_and_cached_source_generation() {
	let h = Harness::new(2).await;
	let target = h.target(0, "put").await;
	let admin = h.f.login().await;
	for owner in 0..2 {
		let session = call(
			&h,
			owner,
			&admin,
			Request {
				method: "GET",
				path: "/auth/session",
				body: Value::Null,
				revision: None,
			},
		)
		.await;
		assert_eq!(session.status, 200);
		assert_eq!(session.body["csrfToken"], admin.csrf);
		h.clients[owner]
			.get_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap();
	}
	let login = Uuid::new_v4().to_string();
	let password = "synthetic-p10-reader-password-canary";
	let created =
		h.f.call(
			"POST",
			"/users",
			json!({"login":login,"displayName":"Читатель стенда","role":"read_only","password":password}),
			&admin,
			None,
			None,
		)
		.await;
	assert_eq!(created.status, 201);
	let reader = h.f.login_as(&login, password).await;
	let credential: Uuid =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT credential_id FROM source_connection WHERE id=$1", &[&h.sources[0].0])
			.await
			.unwrap()
			.get(0);
	let credential_path = format!("/credentials/{credential}");
	let safe = h.f.call("GET", &credential_path, Value::Null, &admin, None, None).await;
	for owner in 0..2 {
		assert_eq!(
			call(
				&h,
				owner,
				&reader,
				Request {
					method: "GET",
					path: "/settings",
					body: Value::Null,
					revision: None
				}
			)
			.await
			.status,
			200
		);
		for (method, path, body) in [
			("GET", credential_path.clone(), Value::Null),
			("POST", format!("{credential_path}/reveal"), json!({"reason":"forbidden"})),
			("PATCH", credential_path.clone(), json!({"name":"forbidden"})),
		] {
			let response = call(
				&h,
				owner,
				&reader,
				Request {
					method,
					path: &path,
					body,
					revision: safe.body["revision"].as_str(),
				},
			)
			.await;
			assert_eq!(response.status, 403);
			assert!(!response.raw.contains("secretAccessKey"));
		}
	}
	let rotated =
		h.f.call(
			"PATCH",
			&credential_path,
			json!({"keyPair":{"accessKeyId":std::env::var("HYDRA_DATA_SOURCE_ACCESS").unwrap(),"secretAccessKey":std::env::var("HYDRA_DATA_SOURCE_SECRET").unwrap()}}),
			&admin,
			safe.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(rotated.status, 202);
	tokio::time::timeout(std::time::Duration::from_secs(30), async {
		loop {
			let ready: bool =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT apply_state='applied' AND applied_generation=generation AND generation>0 FROM backend_credential WHERE profile_id=$1",
						&[&credential],
					)
					.await
					.unwrap()
					.get(0);
			if ready {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	for owner in 0..2 {
		assert_eq!(
			h.clients[owner]
				.get_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.send()
				.await
				.unwrap()
				.body
				.collect()
				.await
				.unwrap()
				.into_bytes()
				.as_ref(),
			b"previous-crash-object"
		);
	}
	let principal_path = format!("/principals/{}", h.keys["key"]["principalId"].as_str().unwrap());
	let principal = h.f.call("GET", &principal_path, Value::Null, &admin, None, None).await;
	assert_eq!(
		h.f.call(
			"PATCH",
			&principal_path,
			json!({"grants":[]}),
			&admin,
			principal.body["revision"].as_str(),
			None
		)
		.await
		.status,
		200
	);
	for client in &h.clients {
		assert_eq!(
			client
				.get_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.send()
				.await
				.unwrap_err()
				.code(),
			Some("AccessDenied")
		);
	}
	let principal = h.f.call("GET", &principal_path, Value::Null, &admin, None, None).await;
	assert_eq!(
		h.f.call(
			"PATCH",
			&principal_path,
			json!({"grants":[{"bucketId":h.bucket,"mode":"simple","access":"read_write"}]}),
			&admin,
			principal.body["revision"].as_str(),
			None
		)
		.await
		.status,
		200
	);
	for client in &h.clients {
		client.head_object().bucket(h.bucket.to_string()).key(&target.key).send().await.unwrap();
	}
	let key_path = format!("/keys/{}", h.keys["key"]["id"].as_str().unwrap());
	let key = h.f.call("GET", &key_path, Value::Null, &admin, None, None).await;
	assert_eq!(
		h.f.call("DELETE", &key_path, json!({}), &admin, key.body["revision"].as_str(), None)
			.await
			.status,
		204
	);
	for client in &h.clients {
		assert!(
			client
				.get_object()
				.bucket(h.bucket.to_string())
				.key(&target.key)
				.send()
				.await
				.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 403))
		);
	}
	for (_, native) in &h.sources {
		native
			.client
			.delete_object()
			.bucket(&native.descriptor.bucket)
			.key(&target.key)
			.send()
			.await
			.unwrap();
	}
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":(["shared-session","read-only","key-revoke","grant-revoke","credentials-generation"].map(|v|json!({"id":format!("T10-WORK-06:{v}"),"pass":true,"owners":2,"warmCache":true})))})
	);
	h.f.stop().await;
}
