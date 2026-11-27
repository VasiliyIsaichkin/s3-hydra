use super::{
	control,
	data::{lb_client, own_key, source},
	support::Fixture,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t06_union_equal_time_different_payloads_block_without_arbitrary_source_priority() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (a_id, a) = source(&f, bucket, 0).await;
	let (b_id, b) = source(&f, bucket, 1).await;
	let key = format!("000-0000-tie-{}", Uuid::new_v4());
	for (native, bytes) in [(&a, b"original-a".as_slice()), (&b, b"original-b".as_slice())] {
		native
			.client
			.put_object()
			.bucket(&native.descriptor.bucket)
			.key(&key)
			.body(bytes.to_vec().into())
			.send()
			.await
			.unwrap();
	}
	let original = a.client.head_object().bucket(&a.descriptor.bucket).key(&key).send().await.unwrap();
	let date = time::OffsetDateTime::from_unix_timestamp(original.last_modified().unwrap().secs())
		.unwrap()
		.format(&time::format_description::well_known::Rfc2822)
		.unwrap();
	let same_date = format!("{}GMT", date.strip_suffix("+0000").unwrap());
	let barrier = format!("tie-{key}");
	assert_eq!(
		control(
			"fault",
			json!({"route":"B","fault":{"kind":"barrier","barrier":barrier,"method":"GET","queryKey":"list-type"}})
		)
		.await,
		200
	);
	let mut db = f.state.pool.get().await.unwrap();
	let tx = db.transaction().await.unwrap();
	tx.execute("UPDATE virtual_bucket SET inventory_complete=false WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	for id in [a_id, b_id] {
		tx.execute(
			"UPDATE bucket_source SET applied_state='initializing',observe_external=false WHERE source_id=$1",
			&[&id],
		)
		.await
		.unwrap();
		tx.execute(
			"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_attach','running')",
			&[&Uuid::new_v4(), &id, &bucket],
		)
		.await
		.unwrap();
	}
	tx.commit().await.unwrap();
	assert_eq!(control("barrier/wait", json!({"route":"B","barrier":barrier})).await, 200);
	tokio::time::timeout(Duration::from_secs(20),async {loop {
		let imported:bool=db.query_one("SELECT EXISTS(SELECT 1 FROM object_head h JOIN object_revision r ON r.id=h.head_revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.origin_source_id=$3)",&[&bucket,&key.as_bytes(),&a_id]).await.unwrap().get(0);
		if imported {break;} tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	assert_eq!(control("fault",json!({"route":"B","fault":{"kind":"response-override","method":"HEAD","path":format!("/{}/{key}",b.descriptor.bucket),"responseHeaders":{"last-modified":same_date}}})).await,200);
	assert_eq!(control("barrier/release", json!({"route":"B","barrier":barrier})).await, 200);
	tokio::time::timeout(Duration::from_secs(25), async {
		loop {
			let conflicted: bool = db
				.query_one(
					"SELECT inventory_complete AND EXISTS(SELECT 1 FROM object_head WHERE bucket_id=$1 AND key_bytes=$2 AND state='conflict') FROM virtual_bucket WHERE id=$1",
					&[&bucket, &key.as_bytes()],
				)
				.await
				.unwrap()
				.get(0);
			if conflicted {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("equal native time with different bytes must be a visible conflict");
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	assert_eq!(
		sdk.get_object().bucket(bucket.to_string()).key(&key).send().await.unwrap_err().code(),
		Some("ServiceUnavailable")
	);
	for (native, bytes) in [(&a, b"original-a".as_slice()), (&b, b"original-b".as_slice())] {
		let got = native.client.get_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
		assert_eq!(
			got.body.collect().await.unwrap().into_bytes().as_ref(),
			bytes,
			"blocked reconciliation must preserve both originals"
		);
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	assert_eq!(control("fault/clear", json!({"route":"B"})).await, 200);
	drop(db);
	f.stop().await;
}
