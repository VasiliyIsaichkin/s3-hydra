use super::{
	control::{control, control_json},
	data, scale_support,
	support::Fixture,
	versioned,
};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

async fn count(f: &Fixture, bucket: Uuid, deleted: bool) -> i64 {
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT count(*) FROM object_head WHERE bucket_id=$1 AND state=$2",
			&[&bucket, &if deleted { "deleted" } else { "live" }],
		)
		.await
		.unwrap()
		.get(0)
}

async fn expected(f: &Fixture, bucket: Uuid, deleted: bool) {
	tokio::time::timeout(Duration::from_secs(240), async {
		while count(f, bucket, deleted).await != 1000 {
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
	})
	.await
	.expect("1000 confirmed changes have a separate whole-case budget");
	versioned::settled_within(f, bucket, Duration::from_secs(240)).await;
}

pub async fn run() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = versioned::unversioned_sources(&f, bucket).await;
	let (aid, a) = &sources[0];
	let b = &sources[1].1;
	super::support::lifecycle::control("stop").await;
	futures_util::stream::iter(0..10000)
		.for_each_concurrent(32, |i| async move {
			for native in [a, b] {
				native
					.client
					.put_object()
					.bucket(&native.descriptor.bucket)
					.key(format!("native-photo-{i:05}"))
					.body(vec![i as u8, 0x11].into())
					.metadata("generation", "initial")
					.send()
					.await
					.unwrap();
			}
		})
		.await;
	// Real OFF->ON management transition establishes a new baseline for these raw objects.
	let admin = f.login().await;
	for (id, _) in &sources {
		let path = format!("/buckets/{bucket}/sources/{id}");
		for enabled in [false, true] {
			let old = f.call("GET", &path, Value::Null, &admin, None, None).await;
			f.expect("PATCH", &path, json!({"observeExternal":enabled}), &admin, old.body["revision"].as_str(), 200)
				.await;
		}
	}
	scale_support::profile("release", 1).await;
	let baseline = scale_support::reconcile(&f, bucket, *aid, Duration::from_secs(90)).await;
	let first_signature = scale_support::signature(&f, *aid).await;
	scale_support::reconcile(&f, bucket, *aid, Duration::from_secs(90)).await;
	assert_eq!(scale_support::signature(&f, *aid).await, first_signature);
	assert_eq!(count(&f, bucket, false).await, 0, "baseline must not import OFF history");
	let pg_before = scale_support::pg(&f).await;
	let resource_before = scale_support::resources();
	let stats_before = control_json("stats", json!({"route":"A"})).await;
	futures_util::stream::iter(0..1000)
		.for_each_concurrent(32, |i| async move {
			a.client
				.put_object()
				.bucket(&a.descriptor.bucket)
				.key(format!("native-photo-{i:05}"))
				.body(vec![i as u8, 0x22].into())
				.metadata("generation", "changed")
				.send()
				.await
				.unwrap();
		})
		.await;
	scale_support::reconcile(&f, bucket, *aid, Duration::from_secs(240)).await;
	expected(&f, bucket, false).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	futures_util::stream::iter(0..1000)
		.for_each_concurrent(16, |i| {
			let sdk = &sdk;
			async move {
				let key = format!("native-photo-{i:05}");
				for (client, bucket) in [
					(&a.client, a.descriptor.bucket.as_str()),
					(&b.client, b.descriptor.bucket.as_str()),
					(sdk, &bucket.to_string()),
				] {
					let get = client.get_object().bucket(bucket).key(&key).send().await.unwrap();
					assert_eq!(get.metadata().unwrap()["generation"], "changed");
					assert_eq!(get.body.collect().await.unwrap().into_bytes().as_ref(), &[i as u8, 0x22]);
				}
			}
		})
		.await;
	futures_util::stream::iter(0..1000)
		.for_each_concurrent(32, |i| async move {
			a.client
				.delete_object()
				.bucket(&a.descriptor.bucket)
				.key(format!("native-photo-{i:05}"))
				.send()
				.await
				.unwrap();
		})
		.await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"barrier","barrier":"t09-native-page-two","method":"GET","queryKey":"continuation-token"}})
		)
		.await,
		200
	);
	let recovery = async {
		assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"t09-native-page-two"})).await, 200);
		assert_eq!(count(&f, bucket, true).await, 0, "partial ordered scan cannot publish mass deletions");
		let owner: Uuid = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT lease_owner FROM observation_checkpoint WHERE source_id=$1", &[aid])
			.await
			.unwrap()
			.get(0);
		let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
		let name = manifest["processes"]
			.as_array()
			.unwrap()
			.iter()
			.find(|p| p["instanceId"] == owner.to_string())
			.unwrap()["name"]
			.as_str()
			.unwrap();
		let index: usize = name.strip_prefix("hydra-").unwrap().parse().unwrap();
		assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
		f.owner
			.get()
			.await
			.unwrap()
			.execute(
				"UPDATE observation_checkpoint SET lease_until=clock_timestamp()-interval '1 second' WHERE source_id=$1",
				&[aid],
			)
			.await
			.unwrap();
		f.owner
			.get()
			.await
			.unwrap()
			.execute("SELECT pg_notify('hydra_observer','native-scale-takeover')", &[])
			.await
			.unwrap();
		assert_eq!(control("barrier/release", json!({"route":"A","barrier":"t09-native-page-two"})).await, 200);
		index
	};
	let (deleted, stopped) = tokio::join!(scale_support::reconcile(&f, bucket, *aid, Duration::from_secs(240)), recovery);
	expected(&f, bucket, true).await;
	assert_eq!(control("restart", json!({"index":stopped})).await, 200);
	for native in [a, b] {
		let mut token = None;
		let mut remaining = 0;
		loop {
			let page = native
				.client
				.list_objects_v2()
				.bucket(&native.descriptor.bucket)
				.set_continuation_token(token)
				.send()
				.await
				.unwrap();
			for object in page.contents() {
				assert_eq!(object.key(), Some(format!("native-photo-{:05}", remaining + 1000).as_str()));
				remaining += 1;
			}
			if page.is_truncated() != Some(true) {
				break;
			}
			token = page.next_continuation_token().map(str::to_owned);
		}
		assert_eq!(remaining, 9000);
	}
	scale_support::save(
		"p09-scale-native-10000.json",
		&json!({"nativeObjectsPerSource":10000,"modifiedAndVerifiedCopies":1000,"confirmedDeletes":1000,"remainingPerSource":9000,"baseline":baseline,"afterRestart":deleted,"signature":first_signature,"pgBefore":pg_before,"pgAfter":scale_support::pg(&f).await,"resourceBefore":resource_before,"resourceAfter":scale_support::resources(),"nativeBefore":stats_before,"nativeAfter":control_json("stats",json!({"route":"A"})).await,"scope":"actual local MinIO bytes, 1000 changes, mass absence, partial scan barrier and hard-kill takeover; not provider performance"}),
	);
	versioned::cleanup_unversioned(&sources).await;
	f.stop().await;
}
