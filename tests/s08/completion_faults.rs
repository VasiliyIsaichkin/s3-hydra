use super::{
	control::{control, control_json},
	data,
	support::Fixture,
};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
async fn t08_complete_embedded_http200_error_is_not_an_ack() {
	Box::pin(fault("embedded-error", false)).await;
}
#[tokio::test]
async fn t08_complete_corrupted_xml_keeps_unknown_publication_fenced() {
	Box::pin(fault("corrupt-response", true)).await;
}
#[tokio::test]
async fn t08_complete_lost_reply_after_commit_never_blindly_replays() {
	Box::pin(fault("lost-response-after-commit", true)).await;
}

async fn fault(kind: &str, applied: bool) {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, native) = data::source(&f, bucket, 0).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-unknown-{}", Uuid::new_v4());
	let previous = b"previous-raw-object";
	native
		.client
		.put_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.body(previous.to_vec().into())
		.send()
		.await
		.unwrap();
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let bytes = vec![6; 1048576];
	let part = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(bytes.clone().into())
		.send()
		.await
		.unwrap();
	let manifest = CompletedMultipartUpload::builder()
		.parts(CompletedPart::builder().part_number(1).e_tag(part.e_tag().unwrap()).build())
		.build();
	assert_eq!(
		control(
			"fault",
			json!({"route":"A","fault":{"kind":kind,"method":"POST","path":format!("/{}/{key}",native.descriptor.bucket),"queryKey":"uploadId"}})
		)
		.await,
		200
	);
	let response = sdk
		.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.multipart_upload(manifest.clone())
		.send()
		.await;
	assert!(response.is_err());
	let before = control_json("stats", json!({"route":"A"})).await;
	let retry = sdk
		.complete_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.multipart_upload(manifest)
		.send()
		.await
		.unwrap_err();
	assert_eq!(retry.code(), Some("OperationAborted"));
	let after = control_json("stats", json!({"route":"A"})).await;
	assert_eq!(before["operations"]["complete"], after["operations"]["complete"]);
	let id = Uuid::parse_str(&upload).unwrap();
	let row=f.state.pool.get().await.unwrap().query_one("SELECT o.state,o.result_revision_id,m.request_phase FROM multipart_upload u JOIN operation o ON o.id=u.completion_operation_id JOIN mutation_attempt m ON m.operation_id=o.id WHERE u.logical_upload_id=$1",&[&id]).await.unwrap();
	assert!(row.get::<_, Option<Uuid>>(1).is_none());
	assert_eq!(row.get::<_, String>(2), "publish_dispatched");
	let raw = native
		.client
		.get_object()
		.bucket(&native.descriptor.bucket)
		.key(&key)
		.send()
		.await
		.unwrap()
		.body
		.collect()
		.await
		.unwrap()
		.into_bytes();
	assert_eq!(raw.as_ref(), if applied { bytes.as_slice() } else { previous });
	let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
	let report = json!({"fault":kind,"physicalApplied":applied,"logicalAck":false,"retryBlocked":true,"nativeCompleteRequests":after["operations"]["complete"],"operationState":row.get::<_,String>(0),"requestPhase":row.get::<_,String>(2),"resolution":"unknown retained; destroying a disposable fixture is not service resolution"});
	let directory = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
		.join(".local/results")
		.join(manifest["runId"].as_str().unwrap());
	std::fs::write(directory.join(format!("p08-unknown-{kind}.json")), serde_json::to_vec_pretty(&report).unwrap()).unwrap();
	f.stop().await;
}
