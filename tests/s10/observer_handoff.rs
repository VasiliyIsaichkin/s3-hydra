use crate::{scenario::Harness, support::lifecycle::fixture_control::control, versioned};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t10_work_04_observer_page_continues_on_peer() {
	let h = Harness::new(0).await;
	let sources = Box::pin(versioned::unversioned_sources(&h.f, h.bucket)).await;
	let (source, native) = &sources[0];
	futures_util::stream::iter(0..1201)
		.for_each_concurrent(32, |i| async move {
			native
				.client
				.put_object()
				.bucket(&native.descriptor.bucket)
				.key(format!("s10-observe-{i:04}"))
				.body(vec![i as u8].into())
				.send()
				.await
				.unwrap();
		})
		.await;
	for index in 0..2 {
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
	}
	let admin = h.f.login().await;
	let path = format!("/buckets/{}/sources/{source}", h.bucket);
	for enabled in [false, true] {
		let old = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
		assert_eq!(
			h.f.call("PATCH", &path, json!({"observeExternal":enabled}), &admin, old.body["revision"].as_str(), None)
				.await
				.status,
			200
		);
	}
	let barrier = Uuid::new_v4().to_string();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"response-barrier","method":"GET","queryKey":"continuation-token","barrier":barrier}})
		)
		.await,
		200
	);
	assert_eq!(control("restart", json!({"index":0})).await, 200);
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":barrier})).await, 200);
	let before =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT scan_id,lease_token,mode_epoch,cursor,pages,lease_owner FROM observation_checkpoint WHERE source_id=$1",
				&[source],
			)
			.await
			.unwrap();
	let scan: Uuid = before.get(0);
	let token: i64 = before.get(1);
	let epoch: i64 = before.get(2);
	let cursor: String = before.get(3);
	assert_eq!(before.get::<_, i64>(4), 1);
	let old_owner: Uuid = before.get(5);
	let first =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT id,xmin::text FROM observed_object WHERE source_id=$1 ORDER BY key_bytes LIMIT 1",
				&[source],
			)
			.await
			.unwrap();
	let row_id: Uuid = first.get(0);
	let xmin: String = first.get(1);
	assert_eq!(control("stop", json!({"index":0,"hard":true})).await, 200);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":barrier})).await, 200);
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE observation_checkpoint SET lease_until=clock_timestamp()-interval '1 second' WHERE source_id=$1 AND lease_owner=$2",
			&[source, &old_owner],
		)
		.await
		.unwrap();
	assert_eq!(control("restart", json!({"index":1})).await, 200);
	h.f.state.pool.get().await.unwrap().batch_execute("NOTIFY hydra_observer").await.unwrap();
	tokio::time::timeout(Duration::from_secs(15), async {
		loop {
			let done: bool =
				h.f.state
					.pool
					.get()
					.await
					.unwrap()
					.query_one(
						"SELECT phase='idle' AND baseline_epoch=mode_epoch AND pages=2 AND objects_listed=1201 FROM observation_checkpoint WHERE source_id=$1",
						&[source],
					)
					.await
					.unwrap()
					.get(0);
			if done {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap();
	let after=h.f.state.pool.get().await.unwrap().query_one("SELECT scan_id,lease_token,mode_epoch,(SELECT count(*) FROM observed_object WHERE source_id=$1),next_run_at>clock_timestamp()+interval '23 hours' FROM observation_checkpoint WHERE source_id=$1",&[source]).await.unwrap();
	assert_eq!(after.get::<_, Uuid>(0), scan);
	assert!(after.get::<_, i64>(1) > token);
	assert_eq!(after.get::<_, i64>(2), epoch);
	assert_eq!(after.get::<_, i64>(3), 1201);
	assert!(after.get::<_, bool>(4));
	let unchanged =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT xmin::text FROM observed_object WHERE id=$1", &[&row_id])
			.await
			.unwrap();
	assert_eq!(unchanged.get::<_, String>(0), xmin);
	let count: i64 =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT count(*) FROM object_revision WHERE bucket_id=$1", &[&h.bucket])
			.await
			.unwrap()
			.get(0);
	assert_eq!(count, 0, "new baseline must not publish old external history");
	assert_eq!(control("fault/clear", json!({"route":"A"})).await, 200);
	versioned::cleanup(&sources).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-WORK-04:observer-page","pass":true,"scanId":scan,"modeEpoch":epoch,"checkpointBefore":cursor,"oldToken":token,"newToken":after.get::<_,i64>(1),"observed":1201,"oldPageTupleUnchanged":true,"logicalPublications":0,"leaseClock":"expired after observed old process death"}]})
	);
	h.f.stop().await;
}
