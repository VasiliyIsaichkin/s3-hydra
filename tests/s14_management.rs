#![deny(unsafe_code)]
#[path = "s14/harness.rs"]
mod harness;
#[path = "s13/pair.rs"]
#[allow(dead_code)]
mod pair;
#[path = "s11/support.rs"]
#[allow(dead_code)]
mod support;
#[path = "s14/topology.rs"]
mod topology;
#[path = "s14/views.rs"]
mod views;

use harness::{App, Login};
use serde_json::{Value, json};
use support::Database;
use uuid::Uuid;

#[tokio::test]
async fn p14_route_contract_is_explicit() {
	let registry: Value = serde_json::from_str(include_str!("../docs/contracts/P14-acceptance-cases.json")).unwrap();
	let routes = registry["operations"].as_array().unwrap();
	assert_eq!(routes.len(), 75);
	assert_eq!(
		routes
			.iter()
			.map(|r| r["path"].as_str().unwrap())
			.collect::<std::collections::BTreeSet<_>>()
			.len(),
		49
	);
	let db = Database::fresh(true).await;
	let app = App::new(&db, json!({})).await;
	let reader = Login::new(&db, false).await;
	let unknown = format!("/buckets/{}/arbitrary", Uuid::new_v4());
	assert_eq!(app.request("GET", &unknown, Some(&reader), &[], Value::Null).await.status, 404);
	assert_eq!(app.request("DELETE", "/settings", Some(&reader), &[], Value::Null).await.status, 404);
	assert_eq!(app.request("GET", "/settings", None, &[], Value::Null).await.status, 401);
	assert_eq!(app.request("GET", "/settings", Some(&reader), &[], Value::Null).await.status, 200);
	let unknown = format!("/users/{}", Uuid::new_v4());
	assert_eq!(app.request("GET", &unknown, Some(&reader), &[], Value::Null).await.status, 403);
}

#[tokio::test]
async fn p14_management_preconditions_and_audit() {
	let db = Database::fresh(true).await;
	let app = App::new(&db, json!({})).await;
	let admin = Login::new(&db, true).await;
	let reader = Login::new(&db, false).await;
	let idem = Uuid::new_v4().to_string();
	let body = json!({"clientAuthMode":"both"});
	for (etag, status) in [(None, 428), (Some("*"), 400), (Some("\"stale\""), 412)] {
		let mut headers = vec![("idempotency-key", idem.as_str())];
		if let Some(value) = etag {
			headers.push(("if-match", value));
		}
		let response = app.request("PATCH", "/settings", Some(&admin), &headers, body.clone()).await;
		assert_eq!(response.status, status);
		let request_id = Uuid::parse_str(&response.headers["x-request-id"]).unwrap();
		assert_eq!(response.json().await["requestId"], request_id.to_string());
		let c = db.pool.get().await.unwrap();
		assert!(
			!c.query_one("SELECT EXISTS(SELECT 1 FROM audit_event WHERE request_id=$1)", &[&request_id])
				.await
				.unwrap()
				.get::<_, bool>(0)
		);
	}
	let deny = app.request("GET", "/audit", Some(&reader), &[("x-request-id", "untrusted")], Value::Null).await;
	assert_eq!(deny.status, 403);
	let deny_id = deny.headers["x-request-id"].clone();
	assert!(Uuid::parse_str(&deny_id).is_ok());
	assert_eq!(deny.json().await["requestId"], deny_id);
	let user = format!("/users/{}", admin.id);
	let current = app.get(&user, &admin).await;
	let etag = format!("\"{}\"", current["revision"].as_str().unwrap());
	let deny = app
		.request(
			"PATCH",
			&user,
			Some(&admin),
			&[("idempotency-key", &idem), ("if-match", &etag)],
			json!({"role":"read_only"}),
		)
		.await;
	assert_eq!(deny.status, 409);
	let last_admin = deny.headers["x-request-id"].clone();
	let audit = app.get("/audit", &admin).await;
	let entries = audit["items"].as_array().unwrap();
	assert!(entries.iter().any(|record| record["requestId"] == deny_id && record["outcome"] == "denied"));
	assert!(entries.iter().any(|record| record["requestId"] == last_admin && record["outcome"] == "denied"));
	assert!(!audit.to_string().contains(&admin.csrf));
}

#[tokio::test]
async fn p14_management_idempotency_replay() {
	let db = Database::fresh(true).await;
	let app = App::new(&db, json!({})).await;
	let admin = Login::new(&db, true).await;
	let old = app.get("/settings", &admin).await;
	let revision = old["revision"].as_str().unwrap();
	let idem = Uuid::new_v4();
	let first = app.patch_settings(&admin, revision, idem, "both").await;
	assert_eq!(first.status, 200);
	let first_id = Uuid::parse_str(&first.headers["x-request-id"]).unwrap();
	let saved = first.json().await;
	let replay = app.patch_settings(&admin, revision, idem, "both").await;
	assert_eq!(replay.status, 200);
	assert_eq!(replay.json().await, saved);
	assert_eq!(app.patch_settings(&admin, revision, idem, "provider_only").await.status, 409);
	{
		let client = db.pool.get().await.unwrap();
		let row = client
			.query_one("SELECT request_id FROM management_idempotency WHERE idempotency_key=$1", &[&idem.to_string()])
			.await
			.unwrap();
		assert_eq!(row.get::<_, Uuid>(0), first_id);
		client
			.execute(
				"UPDATE management_idempotency SET expires_at=clock_timestamp()-interval '1 second' WHERE idempotency_key=$1",
				&[&idem.to_string()],
			)
			.await
			.unwrap();
	}
	assert_eq!(app.patch_settings(&admin, revision, idem, "both").await.status, 412);
	admin.revoke(&db).await;
	assert_eq!(app.patch_settings(&admin, revision, idem, "both").await.status, 401);
}
