use crate::{
	scenario::Harness,
	support::lifecycle::fixture_control::{control, control_json},
};
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
async fn t10_work_03_copy_scope_after_process_handoff() {
	let h = Harness::new(2).await;
	h.multipart_controls().await;
	let source = format!("s10-copy-origin-{}", Uuid::new_v4());
	let destination = format!("s10-copy-destination-{}", Uuid::new_v4());
	h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(&source)
		.body(vec![73; 6 * 1048576].into())
		.send()
		.await
		.unwrap();
	h.wait_copies(&source, 2).await;
	let upload = h.clients[0]
		.create_multipart_upload()
		.bucket(h.bucket.to_string())
		.key(&destination)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let first = h.clients[0]
		.upload_part_copy()
		.bucket(h.bucket.to_string())
		.key(&destination)
		.upload_id(&upload)
		.part_number(1)
		.copy_source(format!("{}/{}", h.bucket, source))
		.send()
		.await
		.unwrap()
		.copy_part_result
		.unwrap();
	assert_eq!(control("stop", json!({"index":0,"hard":true})).await, 200);
	let admin = h.f.login().await;
	let path = format!("/keys/{}", h.keys["key"]["id"].as_str().unwrap());
	let current = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
	assert_eq!(
		h.f.call(
			"PATCH",
			&path,
			json!({"grants":[{"bucketId":h.bucket,"mode":"advanced","operations":["multipart_write","list_multipart"]}]}),
			&admin,
			current.body["revision"].as_str(),
			None
		)
		.await
		.status,
		200
	);
	for (route, physical) in [("A", "local-a"), ("B", "local-b")] {
		assert_eq!(
			control(
				"fault",
				json!({"route":route,"fault":{"kind":"delay","delayMs":0,"method":"GET","path":format!("/{physical}/{source}")}})
			)
			.await,
			200
		);
	}
	let denied = h.clients[1]
		.upload_part_copy()
		.bucket(h.bucket.to_string())
		.key(&destination)
		.upload_id(&upload)
		.part_number(2)
		.copy_source(format!("{}/{}", h.bucket, source))
		.send()
		.await
		.unwrap_err();
	assert_eq!(denied.code(), Some("AccessDenied"));
	assert_eq!(
		h.clients[1]
			.list_parts()
			.bucket(h.bucket.to_string())
			.key(&destination)
			.upload_id(&upload)
			.send()
			.await
			.unwrap()
			.parts()
			.len(),
		1
	);
	for (route, physical) in [("A", "local-a"), ("B", "local-b")] {
		let stats = control_json("stats", json!({"route":route})).await;
		assert_eq!(stats["watchedPaths"][format!("/{physical}/{source}")]["GET"].as_u64().unwrap_or(0), 0);
		assert_eq!(control("fault/clear", json!({"route":route})).await, 200);
	}
	let current = h.f.call("GET", &path, Value::Null, &admin, None, None).await;
	assert_eq!(
		h.f.call(
			"PATCH",
			&path,
			json!({"grants":[{"bucketId":h.bucket,"mode":"simple","access":"read_write"}]}),
			&admin,
			current.body["revision"].as_str(),
			None
		)
		.await
		.status,
		200
	);
	let second = h.clients[1]
		.upload_part_copy()
		.bucket(h.bucket.to_string())
		.key(&destination)
		.upload_id(&upload)
		.part_number(2)
		.copy_source(format!("{}/{}", h.bucket, source))
		.copy_source_range("bytes=100-199")
		.send()
		.await
		.unwrap()
		.copy_part_result
		.unwrap();
	h.clients[1]
		.complete_multipart_upload()
		.bucket(h.bucket.to_string())
		.key(&destination)
		.upload_id(&upload)
		.multipart_upload(
			CompletedMultipartUpload::builder()
				.parts(CompletedPart::builder().part_number(1).e_tag(first.e_tag().unwrap()).build())
				.parts(CompletedPart::builder().part_number(2).e_tag(second.e_tag().unwrap()).build())
				.build(),
		)
		.send()
		.await
		.unwrap();
	let bytes = h.clients[1]
		.get_object()
		.bucket(h.bucket.to_string())
		.key(&destination)
		.send()
		.await
		.unwrap()
		.body
		.collect()
		.await
		.unwrap()
		.into_bytes();
	assert_eq!(bytes.len(), 6 * 1048576 + 100);
	assert!(bytes.iter().all(|b| *b == 73));
	assert_eq!(control("restart", json!({"index":0})).await, 200);
	h.wait_copies(&destination, 2).await;
	for key in [&source, &destination] {
		h.clients[0].delete_object().bucket(h.bucket.to_string()).key(key).send().await.unwrap();
	}
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-WORK-03:copy-scopes","pass":true,"ownerKilled":0,"copyOwner":1,"sourcePermissionRechecked":true,"nativeGetWhenDenied":0,"bytes":bytes.len()}]})
	);
	h.f.stop().await;
}
