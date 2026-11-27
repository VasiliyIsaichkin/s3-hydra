use super::{
	control::{control, control_json},
	data,
	support::Fixture,
};
use serde_json::json;
use uuid::Uuid;

async fn copies(f: &Fixture, bucket: Uuid, key: &str) {
	tokio::time::timeout(std::time::Duration::from_secs(12),async {
		loop {
			let n:i64=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get(0);
			if n==2 {break;}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	}).await.unwrap();
}

#[tokio::test]
async fn t09_photo_get_head_range_and_304_do_not_read_other_sources_or_list() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = data::source(&f, bucket, 0).await;
	let (_, b) = data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-photo-{}", Uuid::new_v4());
	let bytes = vec![79u8; 65536];
	let put = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(bytes.clone().into())
		.send()
		.await
		.unwrap();
	copies(&f, bucket, &key).await;
	let before_a = control_json("stats", json!({"route":"A"})).await;
	let before_b = control_json("stats", json!({"route":"B"})).await;
	let result = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	assert_eq!(result.body.collect().await.unwrap().into_bytes().as_ref(), bytes);
	sdk.head_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	let ranged = sdk.get_object().bucket(bucket.to_string()).key(&key).range("bytes=32-95").send().await.unwrap();
	assert_eq!(ranged.body.collect().await.unwrap().into_bytes().as_ref(), &bytes[32..96]);
	let unchanged = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(&key)
		.if_none_match(put.e_tag().unwrap())
		.send()
		.await;
	assert_eq!(unchanged.unwrap_err().raw_response().unwrap().status().as_u16(), 304);
	let after_a = control_json("stats", json!({"route":"A"})).await;
	let after_b = control_json("stats", json!({"route":"B"})).await;
	assert_eq!(
		after_a["operations"]["get"].as_u64().unwrap() - before_a["operations"]["get"].as_u64().unwrap(),
		2
	);
	assert_eq!(
		after_a["operations"]["head"].as_u64().unwrap() - before_a["operations"]["head"].as_u64().unwrap(),
		1
	);
	for op in ["get", "head", "list"] {
		assert_eq!(before_b["operations"][op], after_b["operations"][op], "healthy primary must not touch B ({op})");
	}
	assert_eq!(before_a["operations"]["list"], after_a["operations"]["list"]);
	for source in [a, b] {
		source.client.delete_object().bucket(&source.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
}

#[tokio::test]
async fn t09_primary_barrier_preserves_parallel_requests_and_secondary_waits() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = data::source(&f, bucket, 0).await;
	let (_, b) = data::source(&f, bucket, 1).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-ordered-{}", Uuid::new_v4());
	let other = format!("{key}-independent");
	for key in [&key, &other] {
		sdk.put_object()
			.bucket(bucket.to_string())
			.key(key)
			.body(b"ordered-photo".to_vec().into())
			.send()
			.await
			.unwrap();
		copies(&f, bucket, key).await;
	}
	let before = control_json("stats", json!({"route":"B"})).await;
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"barrier","barrier":"t09-primary","method":"GET","path":format!("/{}/{key}",a.descriptor.bucket)}})
		)
		.await,
		200
	);
	let client = sdk.clone();
	let name = key.clone();
	let reading = tokio::spawn(async move {
		client
			.get_object()
			.bucket(bucket.to_string())
			.key(name)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes()
	});
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"t09-primary"})).await, 200);
	// A different Key must complete while this request is held at the primary.
	let independent = sdk.get_object().bucket(bucket.to_string()).key(&other).send().await.unwrap();
	assert_eq!(independent.body.collect().await.unwrap().into_bytes().as_ref(), b"ordered-photo");
	let held = control_json("stats", json!({"route":"B"})).await;
	assert_eq!(held["operations"]["get"], before["operations"]["get"]);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"t09-primary"})).await, 200);
	assert_eq!(reading.await.unwrap().as_ref(), b"ordered-photo");
	let healthy = control_json("stats", json!({"route":"B"})).await;
	assert_eq!(healthy["operations"]["get"], before["operations"]["get"]);
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"status","status":503,"method":"GET","path":format!("/{}/{key}",a.descriptor.bucket)}})
		)
		.await,
		200
	);
	let fallback = sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap();
	assert_eq!(fallback.body.collect().await.unwrap().into_bytes().as_ref(), b"ordered-photo");
	let failed = control_json("stats", json!({"route":"B"})).await;
	assert_eq!(failed["operations"]["get"].as_u64().unwrap(), before["operations"]["get"].as_u64().unwrap() + 1);
	for source in [a, b] {
		for key in [&key, &other] {
			source.client.delete_object().bucket(&source.descriptor.bucket).key(key).send().await.unwrap();
		}
	}
	f.stop().await;
}
