use super::{data, support::Fixture};
use serde_json::{Value, json};

#[tokio::test]
async fn t09_concurrent_primary_assignments_and_demotions_keep_exactly_one_primary() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a, _) = data::source(&f, bucket, 0).await;
	let (b, _) = data::source(&f, bucket, 1).await;
	let admin = f.login().await;
	let pa = format!("/buckets/{bucket}/sources/{a}");
	let pb = format!("/buckets/{bucket}/sources/{b}");
	let old_a = f.call("GET", &pa, Value::Null, &admin, None, None).await;
	let old_b = f.call("GET", &pb, Value::Null, &admin, None, None).await;
	let (ra, rb) = tokio::join!(
		f.call("PATCH", &pa, json!({"readPriority":0}), &admin, old_a.body["revision"].as_str(), None),
		f.call("PATCH", &pb, json!({"readPriority":0}), &admin, old_b.body["revision"].as_str(), None)
	);
	assert!([200, 412].contains(&ra.status), "{}", ra.raw);
	assert_eq!(rb.status, 200, "{}", rb.raw);
	let n: i64 = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT count(*) FROM bucket_source WHERE bucket_id=$1 AND read_priority=0", &[&bucket])
		.await
		.unwrap()
		.get(0);
	assert_eq!(n, 1);
	let old_a = f.call("GET", &pa, Value::Null, &admin, None, None).await;
	let old_b = f.call("GET", &pb, Value::Null, &admin, None, None).await;
	let (ra, rb) = tokio::join!(
		f.call("PATCH", &pa, json!({"readPriority":null}), &admin, old_a.body["revision"].as_str(), None),
		f.call("PATCH", &pb, json!({"readPriority":null}), &admin, old_b.body["revision"].as_str(), None)
	);
	assert_eq!(ra.status, 200, "{}", ra.raw);
	assert_eq!(rb.status, 409, "{}", rb.raw);
	let n: i64 = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one("SELECT count(*) FROM bucket_source WHERE bucket_id=$1 AND read_priority=0", &[&bucket])
		.await
		.unwrap()
		.get(0);
	assert_eq!(n, 1);
	f.stop().await;
}
