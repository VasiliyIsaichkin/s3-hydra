#![deny(unsafe_code)]

#[path = "s14/harness.rs"]
mod harness;
#[path = "s11/support.rs"]
#[allow(dead_code)]
mod support;

use harness::{App, Login};
use serde_json::{Value, json};
use support::Database;
use uuid::Uuid;

#[tokio::test]
async fn p15_reveal_audits_active_keys_and_refuses_revoked_or_expired_material() {
	let db = Database::fresh(true).await;
	let app = App::new(&db, json!({})).await;
	let admin = Login::new(&db, true).await;
	let [principal, bucket] = [Uuid::new_v4(), Uuid::new_v4()];
	let pg = db.pool.get().await.unwrap();
	pg.execute("INSERT INTO s3_principal(id,label,state) VALUES($1,'Operator fixture','active')", &[&principal])
		.await
		.unwrap();
	pg.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,'operator-s15-fixture')", &[&bucket])
		.await
		.unwrap();
	let creation = Uuid::new_v4().to_string();
	let created = app
		.request(
			"POST",
			"/keys",
			Some(&admin),
			&[("idempotency-key", &creation)],
			json!({"name":"Fixture key","principalId":principal,"grants":[{"bucketId":bucket,"mode":"simple","access":"read_only"}]}),
		)
		.await;
	assert_eq!(created.status, 201);
	let key = created.json().await;
	let id = Uuid::parse_str(key["key"]["id"].as_str().unwrap()).unwrap();
	let path = format!("/keys/{id}");
	let reveal_path = format!("{path}/reveal");
	let initial = format!("\"{}\"", key["key"]["revision"].as_str().unwrap());
	let reveal_id = Uuid::new_v4().to_string();
	let justification = "Проверка тестового доступа";
	let response = app
		.request(
			"POST",
			&reveal_path,
			Some(&admin),
			&[("if-match", &initial), ("idempotency-key", &reveal_id)],
			json!({"reason":justification}),
		)
		.await;
	assert_eq!(response.status, 200);
	assert_eq!(response.headers["cache-control"], "no-store");
	let request_id = response.headers["x-request-id"].clone();
	let audit = app.get("/audit", &admin).await;
	let event = audit["items"]
		.as_array()
		.unwrap()
		.iter()
		.find(|item| item["requestId"] == request_id)
		.expect("reveal audit entry");
	assert_eq!(event["action"], "key_reveal");
	assert_eq!(event["outcome"], "succeeded");
	assert!(event["reason"].as_str().is_some_and(|reason| !reason.is_empty()));
	assert!(event.get("secretAccessKey").is_none());

	pg.execute("UPDATE key_material SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", &[&id])
		.await
		.unwrap();
	let expired = app
		.request(
			"POST",
			&reveal_path,
			Some(&admin),
			&[("if-match", &initial), ("idempotency-key", &reveal_id)],
			json!({"reason":justification}),
		)
		.await;
	assert_eq!(expired.status, 409);
	let expired = expired.json().await;
	assert_eq!(expired["code"], "KeyInactive");
	assert!(expired.get("secretAccessKey").is_none());
	pg.execute("UPDATE key_material SET expires_at=NULL WHERE id=$1", &[&id]).await.unwrap();
	let revoke = Uuid::new_v4().to_string();
	let deleted = app
		.request(
			"DELETE",
			&path,
			Some(&admin),
			&[("if-match", &initial), ("idempotency-key", &revoke)],
			Value::Null,
		)
		.await;
	assert_eq!(deleted.status, 204);
	let metadata = app.get(&path, &admin).await;
	assert_eq!(metadata["state"], "revoked");
	let fresh = format!("\"{}\"", metadata["revision"].as_str().unwrap());
	let denied_id = Uuid::new_v4().to_string();
	let denied = app
		.request(
			"POST",
			&reveal_path,
			Some(&admin),
			&[("if-match", &fresh), ("idempotency-key", &denied_id)],
			json!({"reason":justification}),
		)
		.await;
	assert_eq!(denied.status, 409);
	let denied = denied.json().await;
	assert_eq!(denied["code"], "KeyInactive");
	assert!(denied.get("secretAccessKey").is_none());
}
