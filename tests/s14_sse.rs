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

fn cursor(snapshot: &Value) -> String {
	snapshot["eventCursor"].as_str().unwrap().to_owned()
}

async fn feed_head(db: &Database) -> i64 {
	db.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT head FROM hydra.ui_feed_state", &[])
		.await
		.unwrap()
		.get(0)
}

async fn next_publication(db: &Database, before: i64) {
	tokio::time::timeout(Duration::from_secs(12), async {
		loop {
			if feed_head(db).await > before {
				break;
			}
			tokio::time::sleep(Duration::from_millis(30)).await;
		}
	})
	.await
	.expect("committed feed head");
}

#[tokio::test]
async fn p14_snapshot_feed_boundary() {
	let db = Database::fresh(true).await;
	let app = App::new(&db, json!({})).await;
	let admin = Login::new(&db, true).await;
	let snapshot = app.snapshot(&admin).await;
	assert_eq!(snapshot["resourceRevisions"].as_array().unwrap().len(), 7);
	for key in ["users", "credentials", "audit", "keys", "sessions"] {
		assert!(snapshot.get(key).is_none());
	}
	let rev = snapshot["settings"]["revision"].as_str().unwrap();
	let patch = app.patch_settings(&admin, rev, Uuid::new_v4(), "both").await;
	assert_eq!(patch.status, 200);
	let updated = patch.json().await;
	let token = cursor(&snapshot);
	let mut stream = app
		.request("GET", "/events?cursor=invalid", Some(&admin), &[("last-event-id", &token)], Value::Null)
		.await;
	assert_eq!(stream.status, 200);
	assert_eq!(stream.headers["content-type"], "text/event-stream");
	let event = stream.event(|v| v["kind"] == "invalidation" && v["resourceType"] == "settings").await;
	assert_eq!(event["revision"], updated["revision"]);
	assert_eq!(app.snapshot(&admin).await["settings"]["clientAuthMode"], "both");
	assert_eq!(app.events(&admin, "corrupt").await.status, 400);
}

#[tokio::test]
async fn p14_feed_restart_retention_and_projection_epoch() {
	let db = Database::fresh(true).await;
	let settings = json!({"journalEvents":5});
	let app = App::new(&db, settings.clone()).await;
	let admin = Login::new(&db, true).await;
	let initial = cursor(&app.snapshot(&admin).await);
	let head = feed_head(&db).await;
	{
		let mut c = db.pool.get().await.unwrap();
		let tx = c.transaction().await.unwrap();
		tx.query_one("SELECT hydra.ui_feed_mark('bucket')", &[]).await.unwrap();
		tx.rollback().await.unwrap();
		assert!(
			!c.query_one("SELECT EXISTS(SELECT 1 FROM hydra.ui_feed_dirty WHERE resource='bucket')", &[])
				.await
				.unwrap()
				.get::<_, bool>(0)
		);
		c.query_one("SELECT hydra.ui_feed_mark('bucket')", &[]).await.unwrap();
	}
	next_publication(&db, head).await;
	drop(app);
	let app = App::new(&db, settings).await;
	let mut stream = app.events(&admin, &initial).await;
	assert_eq!(stream.status, 200);
	let _ = stream.event(|v| v["resourceType"] == "bucket").await;
	drop(stream);
	for _ in 0..6 {
		let head = feed_head(&db).await;
		db.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT hydra.ui_feed_mark('settings')", &[])
			.await
			.unwrap();
		next_publication(&db, head).await;
	}
	let mut expired = app.events(&admin, &initial).await;
	assert_eq!(expired.event(|v| v["kind"] == "resync_required").await["data"]["reason"], "expired_cursor");
	let fresh = cursor(&app.snapshot(&admin).await);
	{
		let c = db.pool.get().await.unwrap();
		c.execute("UPDATE hydra.database_recovery SET epoch=epoch+1,declared_at=clock_timestamp()", &[])
			.await
			.unwrap();
	}
	let mut shifted = app.events(&admin, &fresh).await;
	assert_eq!(shifted.event(|v| v["kind"] == "resync_required").await["data"]["reason"], "epoch_changed");
}

#[tokio::test]
async fn p14_stream_rechecks_authorization_and_budget() {
	let db = Database::fresh(true).await;
	let app = App::new(&db, json!({"maxConnectionsPerSession":2})).await;
	let admin = Login::new(&db, true).await;
	let reader = Login::new(&db, false).await;
	let admin_cursor = cursor(&app.snapshot(&admin).await);
	let reader_cursor = cursor(&app.snapshot(&reader).await);
	let mut a = app.events(&admin, &admin_cursor).await;
	let b = app.events(&admin, &admin_cursor).await;
	assert_eq!((a.status, b.status), (200, 200));
	let overflow = app.events(&admin, &admin_cursor).await;
	assert_eq!(overflow.status, 429);
	assert_eq!(overflow.headers["retry-after"], "2");
	let mut read = app.events(&reader, &reader_cursor).await;
	assert_eq!(read.status, 200);
	admin.revoke(&db).await;
	{
		let c = db.pool.get().await.unwrap();
		c.query_one("SELECT hydra.ui_feed_mark('user'),hydra.ui_feed_mark('settings')", &[])
			.await
			.unwrap();
	}
	let _ = a.event(|v| v["kind"] == "auth_changed").await;
	let event = read
		.event(|v| {
			assert_ne!(v["resourceType"], "user");
			v["resourceType"] == "settings"
		})
		.await;
	assert_eq!(event["kind"], "invalidation");
	assert_eq!(app.events(&admin, &admin_cursor).await.status, 401);
	drop(b);
}
