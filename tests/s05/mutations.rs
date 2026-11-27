use super::{
	auth::{client, own_key},
	publish::source,
	support::Fixture,
};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{Delete, MetadataDirective, ObjectIdentifier},
};
use uuid::Uuid;

#[tokio::test]
async fn t05_mutate_optional_fields_are_not_silently_lost() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	let keys = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		keys["sensitive"]["accessKeyId"].as_str().unwrap(),
		keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let key = format!("s05-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(b"copy".to_vec().into())
		.send()
		.await
		.unwrap();
	let language = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(format!("{key}-language"))
		.content_language("ru")
		.body(b"language".to_vec().into())
		.send()
		.await;
	let language_rejected = language.is_err_and(|e| e.as_service_error().and_then(|e| e.code()) == Some("NotImplemented"));
	let part = sdk.get_object().bucket(bucket.to_string()).key(&key).part_number(1).send().await;
	let part_rejected = part.is_err_and(|e| e.as_service_error().and_then(|e| e.code()) == Some("NotImplemented"));
	let copy = sdk
		.copy_object()
		.bucket(bucket.to_string())
		.key(format!("{key}-copy"))
		.copy_source(format!("{bucket}/{key}"))
		.send()
		.await
		.unwrap();
	let copy_time = copy.copy_object_result().and_then(|r| r.last_modified()).is_some();
	for object in [&key, &format!("{key}-copy"), &format!("{key}-language")] {
		native
			.client
			.delete_object()
			.bucket(&native.descriptor.bucket)
			.key(object)
			.send()
			.await
			.unwrap();
	}
	assert_eq!(
		[language_rejected, part_rejected, copy_time],
		[true, true, true],
		"language rejection / partNumber rejection / Copy LastModified"
	);
	fixture.stop().await;
}

#[tokio::test]
async fn t05_mutate_copy_conditions_metadata_and_durable_delete() {
	let fixture = Fixture::new().await;
	let bucket = fixture.bucket().await;
	let (_, native) = source(&fixture, bucket, 0).await;
	fixture
		.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE virtual_bucket SET inventory_complete=true WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	let keys = own_key(&fixture, bucket, "read_write").await;
	let sdk = client(
		fixture.config.config.listeners.s3,
		keys["sensitive"]["accessKeyId"].as_str().unwrap(),
		keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
	);
	let key = format!("s05-{} +%/source", Uuid::new_v4());
	let target = format!("s05-{}", Uuid::new_v4());
	let first = sdk
		.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.metadata("original", "yes")
		.body(b"copied bytes".to_vec().into())
		.send()
		.await
		.unwrap();
	let encoded = key
		.split('/')
		.map(|s| url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>().replace('+', "%20"))
		.collect::<Vec<_>>()
		.join("/");
	let from = format!("{bucket}/{encoded}");
	let rejected = sdk
		.copy_object()
		.bucket(bucket.to_string())
		.key(&target)
		.copy_source(&from)
		.copy_source_if_match("\"wrong\"")
		.send()
		.await;
	assert_eq!(
		rejected.unwrap_err().as_service_error().and_then(|e| e.code()),
		Some("PreconditionFailed"),
		"T05-MUTATE: source conditions must run before destination mutation"
	);
	let copy = sdk
		.copy_object()
		.bucket(bucket.to_string())
		.key(&target)
		.copy_source(&from)
		.copy_source_if_match(first.e_tag().unwrap())
		.send()
		.await;
	assert!(copy.is_ok(), "CopyObject must use validated logical source bytes");
	let got = sdk.get_object().bucket(bucket.to_string()).key(&target).send().await.unwrap();
	assert_eq!(got.metadata().unwrap().get("original").map(String::as_str), Some("yes"));
	assert_eq!(got.body.collect().await.unwrap().into_bytes().as_ref(), b"copied bytes");
	sdk.copy_object()
		.bucket(bucket.to_string())
		.key(&target)
		.copy_source(&from)
		.metadata_directive(MetadataDirective::Replace)
		.metadata("new", "yes")
		.send()
		.await
		.unwrap();
	let got = sdk.head_object().bucket(bucket.to_string()).key(&target).send().await.unwrap();
	assert!(!got.metadata().unwrap().contains_key("original"));
	assert_eq!(got.metadata().unwrap().get("new").map(String::as_str), Some("yes"));
	let denied = sdk.delete_object().bucket(bucket.to_string()).key(&target).if_match("\"wrong\"").send().await;
	assert_eq!(denied.unwrap_err().as_service_error().and_then(|e| e.code()), Some("PreconditionFailed"));
	sdk.delete_object().bucket(bucket.to_string()).key(&target).send().await.unwrap();
	assert_eq!(
		sdk.get_object()
			.bucket(bucket.to_string())
			.key(&target)
			.send()
			.await
			.unwrap_err()
			.as_service_error()
			.and_then(|e| e.code()),
		Some("NoSuchKey")
	);
	let db = fixture.state.pool.get().await.unwrap();
	let row = db
		.query_one(
			"SELECT h.state,EXISTS(SELECT 1 FROM delete_record d WHERE d.delete_revision=h.head_revision_id) FROM object_head h WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &target.as_bytes()],
		)
		.await
		.unwrap();
	assert_eq!(row.get::<_, String>(0), "deleted");
	assert!(row.get::<_, bool>(1));
	drop(db);
	assert!(native.client.head_object().bucket(&native.descriptor.bucket).key(&target).send().await.is_err());
	sdk.delete_object().bucket(bucket.to_string()).key(&target).send().await.unwrap();
	let batch = sdk
		.delete_objects()
		.bucket(bucket.to_string())
		.delete(
			Delete::builder()
				.objects(ObjectIdentifier::builder().key(&key).build().unwrap())
				.objects(ObjectIdentifier::builder().key(&target).version_id(Uuid::new_v4().to_string()).build().unwrap())
				.build()
				.unwrap(),
		)
		.send()
		.await
		.unwrap();
	assert_eq!(batch.deleted().len(), 1);
	assert_eq!(batch.errors().len(), 1);
	assert!(native.client.head_object().bucket(&native.descriptor.bucket).key(&key).send().await.is_err());
	fixture.stop().await;
}
