use super::{data, reconcile, support::Fixture};
use futures_util::StreamExt;
use uuid::Uuid;

#[tokio::test]
async fn t09_initial_inventory_supplies_baseline_without_an_extra_full_scan() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	data::source(&f, bucket, 0).await;
	let other = f.bucket().await;
	let (source, _) = data::source(&f, other, 1).await;
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("DELETE FROM bucket_source WHERE source_id=$1", &[&source])
		.await
		.unwrap();
	assert_eq!(
		super::control::control(
			"fault",
			serde_json::json!({"route":"B","fault":{"kind":"status","status":503,"method":"GET","queryKey":"max-keys","queryValue":"1000"}})
		)
		.await,
		200
	);
	let admin = f.login().await;
	let old = f.call("GET", &format!("/buckets/{bucket}"), serde_json::Value::Null, &admin, None, None).await;
	let attach = f
		.call(
			"POST",
			&format!("/buckets/{bucket}/sources"),
			serde_json::json!({"sourceId":source}),
			&admin,
			old.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(attach.status, 202);
	tokio::time::timeout(std::time::Duration::from_secs(12),async {loop {
		let row=f.state.pool.get().await.unwrap().query_one("SELECT b.applied_state,COALESCE(o.baseline_epoch=b.mode_epoch,false),o.next_run_at>clock_timestamp()+interval '23 hours' FROM bucket_source b LEFT JOIN observation_checkpoint o ON o.binding_id=b.id WHERE b.bucket_id=$1 AND b.source_id=$2",&[&bucket,&source]).await.unwrap();
		if row.get::<_,String>(0)=="active" {
			assert!(row.get::<_,bool>(1),"the same committed inventory must establish the observer baseline");
			assert!(row.get::<_,bool>(2));
			break;
		}
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	}}).await.unwrap();
	assert_eq!(super::control::control("fault/clear", serde_json::json!({"route":"B"})).await, 200);
	f.stop().await;
}

async fn rows(f: &Fixture, source: Uuid) -> Vec<(Uuid, String, String, String)> {
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.query(
			"SELECT id,xmin::text,ctid::text,xmax::text FROM observed_object WHERE source_id=$1 ORDER BY key_bytes,native_version_id",
			&[&source],
		)
		.await
		.unwrap()
		.into_iter()
		.map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
		.collect()
}

#[tokio::test]
async fn t09_native_pagination_and_unchanged_pass_do_not_rewrite_observations() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, native) = data::source(&f, bucket, 0).await;
	let prefix = format!("t09-page-{}-", Uuid::new_v4());
	futures_util::stream::iter(0..1201)
		.for_each_concurrent(32, |i| {
			let native = &native;
			let key = format!("{prefix}{i:04}");
			async move {
				native
					.client
					.put_object()
					.bucket(&native.descriptor.bucket)
					.key(key)
					.body(vec![i as u8].into())
					.send()
					.await
					.unwrap();
			}
		})
		.await;
	let first = reconcile(&f, bucket, source).await;
	assert_eq!(first["observer"]["baselineReady"], true);
	let before = rows(&f, source).await;
	assert!(before.len() >= 1201);
	let second = reconcile(&f, bucket, source).await;
	let after = rows(&f, source).await;
	assert_eq!(
		after, before,
		"unchanged pass must retain physical tuple identity; only checkpoint writes are allowed"
	);
	assert_eq!(second["observer"]["modeEpoch"], first["observer"]["modeEpoch"]);
	let row = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT pages,extract(epoch FROM next_run_at-last_success)::double precision FROM observation_checkpoint WHERE source_id=$1",
			&[&source],
		)
		.await
		.unwrap();
	assert!(row.get::<_, i64>(0) >= 2);
	assert!(row.get::<_, f64>(1) >= 86400.0, "next scan starts24h after completion, without catch-up");
	futures_util::stream::iter(0..1201)
		.for_each_concurrent(32, |i| {
			let native = &native;
			let key = format!("{prefix}{i:04}");
			async move {
				native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
			}
		})
		.await;
	f.stop().await;
}
