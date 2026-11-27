use super::{
	auth::{client, own_key},
	publish::source,
	support::Fixture,
};
use uuid::Uuid;

#[tokio::test]
async fn t05_read_logical_headers_range_and_conditions() {
	use aws_sdk_s3::error::ProvideErrorMetadata;
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (source_id, native) = source(&fixture, bucket, 0).await;
	// This legacy fixture seeds basic I/O only. Range first-use requires actual
	// positive/negative native evidence, as a source admitted through P04 provides.
	let journal = s3_hydra::sources::journal::Journal::start(fixture.state.pool.clone(), source_id, 0, 0)
		.await
		.unwrap();
	let mut probe = s3_hydra::sources::probe::Probe {
		native: &native,
		journal: &journal,
		evidence: Vec::new(),
	};
	let checked = probe.io_matrix().await;
	let clean = probe.cleanup().await;
	checked.unwrap();
	clean.unwrap();
	let key = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		key["sensitive"]["accessKeyId"].as_str().unwrap(),
		key["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let object = format!("s05-{}", Uuid::new_v4());
	let data = b"0123456789abcdef".to_vec();
	let put = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&object)
		.content_type("application/octet-stream")
		.body(data.clone().into())
		.send()
		.await
		.unwrap();
	let result = sdk.get_object().bucket(bucket.to_string()).key(&object).send().await;
	assert!(result.is_ok(), "T05-READ: GET must read exact logical revision");
	let get = result.unwrap();
	assert_eq!(get.e_tag(), put.e_tag());
	assert_eq!(get.body.collect().await.unwrap().into_bytes().as_ref(), data);
	for (range, bytes) in [("bytes=2-5", b"2345".as_slice()), ("bytes=12-", b"cdef"), ("bytes=-4", b"cdef")] {
		let get = sdk.get_object().bucket(bucket.to_string()).key(&object).range(range).send().await.unwrap();
		assert!(get.content_range().is_some());
		assert_eq!(get.body.collect().await.unwrap().into_bytes().as_ref(), bytes);
	}
	let head = sdk
		.head_object()
		.bucket(bucket.to_string())
		.key(&object)
		.range("bytes=2-5")
		.send()
		.await
		.unwrap();
	assert_eq!(head.content_length(), Some(4));
	let invalid = sdk.get_object().bucket(bucket.to_string()).key(&object).range("bytes=999-").send().await;
	assert!(invalid.is_err());
	assert_eq!(
		invalid.err().unwrap().raw_response().unwrap().headers().get("content-range"),
		Some(format!("bytes */{}", data.len()).as_str())
	);
	let failed = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(&object)
		.if_match("\"wrong\"")
		.send()
		.await
		.err()
		.unwrap();
	assert_eq!(failed.as_service_error().and_then(|e| e.code()), Some("PreconditionFailed"));
	let unmodified = sdk
		.get_object()
		.bucket(bucket.to_string())
		.key(&object)
		.if_none_match(put.e_tag().unwrap())
		.send()
		.await;
	assert!(unmodified.is_err());
	let read = sdk.get_object().bucket(bucket.to_string()).key(&object);
	for accepted in [
		read.clone().if_match(format!("\"wrong\",{}", put.e_tag().unwrap())),
		read.clone()
			.if_match(put.e_tag().unwrap())
			.if_unmodified_since(aws_sdk_s3::primitives::DateTime::from_secs(0)),
		read.clone()
			.if_none_match("\"wrong\"")
			.if_modified_since(aws_sdk_s3::primitives::DateTime::from_secs(4_000_000_000)),
	] {
		assert_eq!(accepted.send().await.unwrap().body.collect().await.unwrap().into_bytes().as_ref(), data);
	}
	for (conditional, status) in [
		(read.clone().if_none_match("*"), 304),
		(read.clone().if_modified_since(aws_sdk_s3::primitives::DateTime::from_secs(4_000_000_000)), 304),
		(read.clone().if_unmodified_since(aws_sdk_s3::primitives::DateTime::from_secs(0)), 412),
	] {
		assert_eq!(conditional.send().await.unwrap_err().raw_response().unwrap().status().as_u16(), status);
	}
	let empty = format!("s05-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&empty)
		.body(Vec::new().into())
		.send()
		.await
		.unwrap();
	let damaged = Uuid::new_v4();
	let db = fixture.state.pool.get().await.unwrap();
	db.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,parent_revision_ids,logical_version_id,kind,bytes_count,sha256,logical_etag,logical_last_modified,metadata,origin_site) SELECT $3,r.bucket_id,r.key_bytes,r.key_hash,r.parent_revision_ids,$4,r.kind,r.bytes_count,$5,r.logical_etag,r.logical_last_modified,r.metadata,r.origin_site FROM object_revision r JOIN object_head h ON h.head_revision_id=r.id WHERE h.bucket_id=$1 AND h.key_bytes=$2", &[&bucket,&empty.as_bytes(),&damaged,&Uuid::new_v4(),&vec![1u8;32]]).await.unwrap();
	db.execute("INSERT INTO replica_state SELECT $1,source_id,$2,native_version_id,native_etag,native_mtime,verified_size,verified_hash,generation,state,last_verified FROM replica_state WHERE revision_id=(SELECT head_revision_id FROM object_head WHERE bucket_id=$3 AND key_bytes=$4)", &[&damaged,&db.query_one("SELECT logical_version_id FROM object_revision WHERE id=$1",&[&damaged]).await.unwrap().get::<_,Uuid>(0),&bucket,&empty.as_bytes()]).await.unwrap();
	db.execute(
		"UPDATE object_head SET head_revision_id=$3 WHERE bucket_id=$1 AND key_bytes=$2",
		&[&bucket, &empty.as_bytes(), &damaged],
	)
	.await
	.unwrap();
	drop(db);
	let corrupt_empty = sdk.get_object().bucket(bucket.to_string()).key(&empty).send().await;
	assert!(corrupt_empty.is_err(), "empty body integrity must be validated before successful headers");
	native
		.client
		.delete_object()
		.bucket(&native.descriptor.bucket)
		.key(&empty)
		.send()
		.await
		.unwrap();
	native
		.client
		.delete_object()
		.bucket(&native.descriptor.bucket)
		.key(&object)
		.send()
		.await
		.unwrap();
	fixture.stop().await;
}
