use crate::{scenario::Harness, support::lifecycle::fixture_control::control};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use s3_hydra::state::{StateError, instances, jobs};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn t10_work_02_job_token_and_heartbeat_are_separate() {
	let h = Harness::new(1).await;
	let target = h.target(0, "put").await;
	let db = h.f.state.pool.get().await.unwrap();
	let revision: Uuid = db
		.query_one(
			"SELECT head_revision_id FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
			&[&h.bucket, &target.key.as_bytes()],
		)
		.await
		.unwrap()
		.get(0);
	let id = Uuid::new_v4();
	db.execute(
		"INSERT INTO repair_job(id,revision_id,destination_source_id,kind) VALUES($1,$2,$3,'verify')",
		&[&id, &revision, &h.sources[0].0],
	)
	.await
	.unwrap();
	drop(db);
	let old = jobs::claim(&h.f.state.pool, Uuid::new_v4(), 10000).await.unwrap().unwrap();
	assert_eq!(old.id, id);
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("UPDATE repair_job SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1", &[&id])
		.await
		.unwrap();
	let current = jobs::claim(&h.f.state.pool, Uuid::new_v4(), 10000).await.unwrap().unwrap();
	assert!(current.token > old.token);
	assert_ne!(current.owner, old.owner);
	let site = h.f.config.config.site_id;
	instances::register(&h.f.state.pool, site, old.owner).await.unwrap();
	instances::register(&h.f.state.pool, site, current.owner).await.unwrap();
	instances::heartbeat(&h.f.state.pool, site, old.owner).await.unwrap();
	assert!(matches!(jobs::retry(&h.f.state.pool, &old, 0).await, Err(StateError::StaleLease)));
	let row =
		h.f.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one("SELECT lease_owner,lease_token,state FROM repair_job WHERE id=$1", &[&id])
			.await
			.unwrap();
	assert_eq!(row.get::<_, Uuid>(0), current.owner);
	assert_eq!(row.get::<_, i64>(1), current.token);
	assert_eq!(row.get::<_, String>(2), "leased");
	jobs::retry(&h.f.state.pool, &current, 1000).await.unwrap();
	h.f.state
		.pool
		.get()
		.await
		.unwrap()
		.execute("DELETE FROM repair_job WHERE id=$1", &[&id])
		.await
		.unwrap();
	h.cleanup_target(&target).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":(["lease-takeover","late-result","old-heartbeat"].map(|v|json!({"id":format!("T10-WORK-02:{v}"),"pass":true,"oldToken":old.token,"newToken":current.token,"nativeFencingClaimed":false})))})
	);
	h.f.stop().await;
}

#[tokio::test]
async fn t10_work_03_multipart_handoff_both_owners() {
	let h = Harness::new(2).await;
	h.multipart_controls().await;
	for owner in 0..2 {
		let other = 1 - owner;
		let target = h.target(owner, "put").await;
		let upload = h.clients[owner]
			.create_multipart_upload()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.send()
			.await
			.unwrap()
			.upload_id
			.unwrap();
		let first = h.clients[owner]
			.upload_part()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.upload_id(&upload)
			.part_number(1)
			.body(vec![19; 5 * 1048576].into())
			.send()
			.await
			.unwrap();
		for index in 0..2 {
			assert_eq!(control("stop", json!({"index":index,"hard":true})).await, 200);
		}
		for index in 0..2 {
			assert_eq!(control("restart", json!({"index":index})).await, 200);
		}
		let second = h.clients[other]
			.upload_part()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.upload_id(&upload)
			.part_number(2)
			.body(vec![71; 1048576].into())
			.send()
			.await
			.unwrap();
		assert_eq!(control("stop", json!({"index":owner,"hard":true})).await, 200);
		let listed = h.clients[other]
			.list_parts()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.upload_id(&upload)
			.send()
			.await
			.unwrap();
		assert_eq!(listed.parts().len(), 2);
		assert_eq!(listed.parts()[0].e_tag(), first.e_tag());
		assert_eq!(listed.parts()[1].e_tag(), second.e_tag());
		let manifest = CompletedMultipartUpload::builder()
			.parts(CompletedPart::builder().part_number(1).e_tag(first.e_tag().unwrap()).build())
			.parts(CompletedPart::builder().part_number(2).e_tag(second.e_tag().unwrap()).build())
			.build();
		let result = h.clients[other]
			.complete_multipart_upload()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.upload_id(&upload)
			.multipart_upload(manifest.clone())
			.send()
			.await
			.unwrap();
		let repeated = h.clients[other]
			.complete_multipart_upload()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.upload_id(&upload)
			.multipart_upload(manifest)
			.send()
			.await
			.unwrap();
		assert_eq!(result.e_tag(), repeated.e_tag());
		let bytes = h.clients[other]
			.get_object()
			.bucket(h.bucket.to_string())
			.key(&target.key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes();
		assert_eq!(bytes.len(), 6 * 1048576);
		assert!(bytes[..5 * 1048576].iter().all(|b| *b == 19));
		assert!(bytes[5 * 1048576..].iter().all(|b| *b == 71));
		assert_eq!(control("restart", json!({"index":owner})).await, 200);
		h.wait_copies(&target.key, 2).await;
		for (_, native) in &h.sources {
			let raw = native
				.client
				.get_object()
				.bucket(&native.descriptor.bucket)
				.key(&target.key)
				.send()
				.await
				.unwrap()
				.body
				.collect()
				.await
				.unwrap()
				.into_bytes();
			assert_eq!(raw, bytes);
		}
		assert_eq!(h.count(&target.key, "object_revision").await, 2);
		h.cleanup_target(&target).await;
		println!(
			"p10_evidence: {}",
			json!({"pass":true,"variants":[{"id":format!("T10-WORK-03:create{owner}-kill{owner}-complete{other}"),"pass":true,"bytes":bytes.len(),"sameUploadId":true,"nativeCopies":2,"restartBoth":true}]})
		);
	}
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-WORK-03:restart-both","pass":true}]})
	);
	h.f.stop().await;
}
