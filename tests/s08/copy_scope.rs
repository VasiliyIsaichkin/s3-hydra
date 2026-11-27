use super::{control::control, data, support::Fixture};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
async fn t08_copy_cross_bucket_scopes_are_persisted_and_revocation_is_rechecked() {
	Box::pin(scopes()).await;
}
async fn scopes() {
	let f = Fixture::new().await;
	let source = f.bucket().await;
	let destination = f.bucket().await;
	let (_, native) = data::source(&f, source, 0).await;
	let (destination_source, _) = data::source(&f, destination, 1).await;
	// A fixture route is independent of the logical bucket's read primary.
	f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute(
			"UPDATE bucket_source SET read_priority=0 WHERE bucket_id=$1 AND source_id=$2",
			&[&destination, &destination_source],
		)
		.await
		.unwrap();
	let source_key = format!("t08-scoped-source-{}", Uuid::new_v4());
	let target = format!("t08-scoped-target-{}", Uuid::new_v4());
	let writer = data::own_key(&f, source, "read_write").await;
	let writer = data::lb_client(&f, &writer, source);
	writer
		.put_object()
		.bucket(source.to_string())
		.key(&source_key)
		.body(vec![41; 6 * 1048576].into())
		.send()
		.await
		.unwrap();
	let admin = f.login().await;
	let grants = json!([{"bucketId":source,"mode":"advanced","operations":["get_object"]},{"bucketId":destination,"mode":"advanced","operations":["multipart_write","list_multipart","get_object"]}]);
	let principal = f
		.call("POST", "/principals", json!({"name":"part-copy","grants":grants}), &admin, None, None)
		.await;
	assert_eq!(principal.status, 201);
	let owner = principal.body["id"].as_str().unwrap();
	let make = |grants: Value| {
		f.call(
			"POST",
			"/keys",
			json!({"name":"copy-key","principalId":owner,"grants":grants}),
			&admin,
			None,
			None,
		)
	};
	let full = make(grants.clone()).await;
	assert_eq!(full.status, 201);
	let sdk = data::lb_client(&f, &full.body, destination);
	let upload = sdk
		.create_multipart_upload()
		.bucket(destination.to_string())
		.key(&target)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	for grants in [
		json!([{"bucketId":destination,"mode":"advanced","operations":["multipart_write"]}]),
		json!([{"bucketId":source,"mode":"advanced","operations":["get_object"]}]),
	] {
		let key = make(grants).await;
		assert_eq!(key.status, 201);
		let limited = data::lb_client(&f, &key.body, destination);
		let denied = limited
			.upload_part_copy()
			.bucket(destination.to_string())
			.key(&target)
			.upload_id(&upload)
			.part_number(1)
			.copy_source(format!("{source}/{source_key}"))
			.send()
			.await
			.unwrap_err();
		assert_eq!(denied.code(), Some("AccessDenied"));
	}
	let part = sdk
		.upload_part_copy()
		.bucket(destination.to_string())
		.key(&target)
		.upload_id(&upload)
		.part_number(1)
		.copy_source(format!("{source}/{source_key}"))
		.send()
		.await
		.unwrap();
	let authorization: Value = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT authorization_context FROM multipart_part_write WHERE upload_id=$1 AND state='accepted'",
			&[&Uuid::parse_str(&upload).unwrap()],
		)
		.await
		.unwrap()
		.get(0);
	assert!(
		authorization["checks"]
			.as_array()
			.unwrap()
			.iter()
			.any(|p| p["bucket"] == source.to_string() && p["operation"] == "get_object")
	);
	sdk.complete_multipart_upload()
		.bucket(destination.to_string())
		.key(&target)
		.upload_id(&upload)
		.multipart_upload(
			CompletedMultipartUpload::builder()
				.parts(
					CompletedPart::builder()
						.part_number(1)
						.e_tag(part.copy_part_result().unwrap().e_tag().unwrap())
						.build(),
				)
				.build(),
		)
		.send()
		.await
		.unwrap();
	let revoking = format!("{target}-revoke");
	let upload = sdk
		.create_multipart_upload()
		.bucket(destination.to_string())
		.key(&revoking)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":"barrier","barrier":"copy-source-revoke","method":"GET","path":format!("/{}/{source_key}",native.descriptor.bucket)}})
		)
		.await,
		200
	);
	let client = sdk.clone();
	let to = revoking.clone();
	let uid = upload.clone();
	let request = tokio::spawn(async move {
		client
			.upload_part_copy()
			.bucket(destination.to_string())
			.key(to)
			.upload_id(uid)
			.part_number(1)
			.copy_source(format!("{source}/{source_key}"))
			.send()
			.await
	});
	assert_eq!(control("barrier/wait", json!({"route":"A","barrier":"copy-source-revoke"})).await, 200);
	let path = format!("/principals/{owner}");
	let current = f.call("GET", &path, json!({}), &admin, None, None).await;
	let changed = f
		.call(
			"PATCH",
			&path,
			json!({"grants":[{"bucketId":destination,"mode":"advanced","operations":["multipart_write","list_multipart","get_object"]}]}),
			&admin,
			current.body["revision"].as_str(),
			None,
		)
		.await;
	assert_eq!(changed.status, 200);
	assert_eq!(control("barrier/release", json!({"route":"A","barrier":"copy-source-revoke"})).await, 200);
	let denied = request.await.unwrap().unwrap_err();
	assert_eq!(denied.code(), Some("AccessDenied"));
	let parts = sdk
		.list_parts()
		.bucket(destination.to_string())
		.key(&revoking)
		.upload_id(&upload)
		.send()
		.await
		.unwrap();
	assert!(parts.parts().is_empty());
	sdk.abort_multipart_upload()
		.bucket(destination.to_string())
		.key(&revoking)
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	f.stop().await;
}
