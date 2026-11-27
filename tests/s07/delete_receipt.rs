use super::{control::control, data, support::Fixture, versioned};
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn t07_delete_raw_receipt_survives_crash_before_absence_confirmation() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "delete-before-confirmation";
	for route in ["A", "B"] {
		assert_eq!(
			control(
				"fault",
				json!({"route":route,"fault":{"kind":"barrier","barrier":format!("raw-delete-{route}"),"method":"GET","queryKey":"versions"}})
			)
			.await,
			200
		);
	}
	let name = bucket.to_string();
	let deleting = tokio::spawn(async move { sdk.delete_object().bucket(name).key(key).send().await });
	let (a, b) = tokio::join!(
		control("barrier/wait", json!({"route":"A","barrier":"raw-delete-A"})),
		control("barrier/wait", json!({"route":"B","barrier":"raw-delete-B"}))
	);
	assert_eq!((a, b), (200, 200));
	let saved:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM mutation_attempt m JOIN operation o ON o.id=m.operation_id WHERE o.bucket_id=$1 AND o.key_bytes=$2 AND m.request_phase='native_completed' AND m.native_result->>'kind'='delete'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
	for index in [0, 1] {
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	}
	for route in ["A", "B"] {
		assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
	}
	let ack = deleting.await.unwrap().is_ok();
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE object_lease SET expires_at=clock_timestamp() WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap();
	for index in [0, 1] {
		assert_eq!(control("restart", json!({"index":index})).await, 200);
	}
	let recovered=tokio::time::timeout(Duration::from_secs(10),async{loop{
		let complete:bool=f.state.pool.get().await.unwrap().query_one("SELECT EXISTS(SELECT 1 FROM object_head h WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND h.state='deleted' AND (SELECT count(*) FROM replica_state r WHERE r.revision_id=h.head_revision_id AND r.state='verified' AND r.delete_outcome='absent')=2)",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
		if complete{break;}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.is_ok();
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert_eq!(saved, 2, "completed native DELETE receipts must be durable before subsequent verification I/O");
	assert!(!ack, "the client must not see success before PG publication");
	assert!(
		recovered,
		"another instance must verify saved receipts and publish the known deletion without repeating DELETE"
	);
}
