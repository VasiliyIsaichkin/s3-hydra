use super::{
	control::{control, tcp},
	data,
	support::Fixture,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn t08_parts_parallel_generations_have_native_parts_and_preserve_the_current_object() {
	Box::pin(parallel()).await;
}

async fn parallel() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-parts-{}", Uuid::new_v4());
	for (_, source) in &sources {
		source
			.client
			.put_object()
			.bucket(&source.descriptor.bucket)
			.key(&key)
			.body(b"previous-object".to_vec().into())
			.send()
			.await
			.unwrap();
	}
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	let id = Uuid::parse_str(&upload).unwrap();
	// A short, explicit source pause must not permanently discard a healthy
	// multipart replica. It is a fault duration, not a sleep used to order a race.
	assert_eq!(control("fault", json!({"route":"B","fault":{"kind":"delay","delayMs":500,"method":"PUT","path":format!("/{}/{key}",sources[1].1.descriptor.bucket),"queryKey":"partNumber","queryValue":"1"}})).await, 200);
	let outcome: Result<_, String> = async {
		let (a, b) = tokio::join!(
			sdk.upload_part()
				.bucket(bucket.to_string())
				.key(&key)
				.upload_id(&upload)
				.part_number(1)
				.body(vec![49; 5 * 1048576].into())
				.send(),
			sdk.upload_part()
				.bucket(bucket.to_string())
				.key(&key)
				.upload_id(&upload)
				.part_number(2)
				.body(vec![50; 1048576].into())
				.send()
		);
		let first = a.map_err(|e| e.code().unwrap_or("Transport").to_owned())?.e_tag.unwrap();
		let second = b.map_err(|e| e.code().unwrap_or("Transport").to_owned())?.e_tag.unwrap();
		let repeated = sdk
			.upload_part()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.part_number(1)
			.body(vec![49; 5 * 1048576].into())
			.send()
			.await
			.map_err(|e| e.code().unwrap_or("Transport").to_owned())?
			.e_tag
			.unwrap();
		let listed = sdk
			.list_parts()
			.bucket(bucket.to_string())
			.key(&key)
			.upload_id(&upload)
			.send()
			.await
			.map_err(|e| e.code().unwrap_or("Transport").to_owned())?;
		tokio::time::timeout(Duration::from_secs(5), async {
			loop {
				let settled: bool = f.state.pool.get().await.unwrap().query_one("SELECT NOT EXISTS(SELECT 1 FROM multipart_part_native n JOIN multipart_part_write w ON w.id=n.write_id WHERE w.upload_id=$1 AND n.state IN ('prepared','dispatched'))", &[&id]).await.unwrap().get(0);
				if settled { break; }
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		}).await.unwrap();
		let rows = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query("SELECT source_id,native_upload_id FROM multipart_source WHERE upload_id=$1", &[&id])
			.await
			.unwrap();
		let mut native_parts = true;
		for (source_id, source) in &sources {
			let native: String = rows.iter().find(|r| r.get::<_, Uuid>(0) == *source_id).unwrap().get(1);
			let parts = source
				.client
				.list_parts()
				.bucket(&source.descriptor.bucket)
				.key(&key)
				.upload_id(native)
				.send()
				.await
				.unwrap();
			native_parts &= parts.parts().len() == 2 && parts.parts()[0].size() == Some(5 * 1048576) && parts.parts()[1].size() == Some(1048576);
		}
		Ok((
			first,
			second,
			repeated,
			listed.parts().iter().map(|p| (p.part_number(), p.size())).collect::<Vec<_>>(),
			native_parts,
		))
	}
	.await;
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.send()
		.await
		.unwrap();
	for (_, source) in &sources {
		let old = source
			.client
			.get_object()
			.bucket(&source.descriptor.bucket)
			.key(&key)
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes();
		assert_eq!(old.as_ref(), b"previous-object");
		source.client.delete_object().bucket(&source.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
	let (first, second, repeated, parts, native) = outcome.expect("UploadPart must accept a validated shared manifest");
	// Independent Bun/node:crypto MD5 oracle for constant input bytes, recorded in docs.
	assert_eq!(first, "\"2b5c91ad399409ec9b409b66f5bb00fb\"");
	assert_eq!(second, "\"36f2a785be852f732e2d2fd3daa4cd1b\"");
	assert_eq!(repeated, first);
	assert_eq!(parts, vec![(Some(1), Some(5 * 1048576)), (Some(2), Some(1048576))]);
	assert!(native);
}

#[tokio::test]
async fn t08_parts_disjoint_sources_cannot_ack_an_unassemblable_manifest() {
	Box::pin(anchor()).await;
}

async fn anchor() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let _sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t08-anchor-{}", Uuid::new_v4());
	let upload = sdk
		.create_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.send()
		.await
		.unwrap()
		.upload_id
		.unwrap();
	tcp("edge-B", false).await;
	let first = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(1)
		.body(vec![49; 5 * 1048576].into())
		.send()
		.await;
	tcp("edge-B", true).await;
	tcp("edge-A", false).await;
	let disjoint = sdk
		.upload_part()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(&upload)
		.part_number(2)
		.body(vec![50; 1048576].into())
		.send()
		.await;
	tcp("edge-A", true).await;
	let listed = sdk.list_parts().bucket(bucket.to_string()).key(&key).upload_id(&upload).send().await.unwrap();
	sdk.abort_multipart_upload()
		.bucket(bucket.to_string())
		.key(&key)
		.upload_id(upload)
		.send()
		.await
		.unwrap();
	f.stop().await;
	assert!(first.is_ok(), "one complete native anchor may acknowledge a part");
	assert!(disjoint.is_err(), "separate A-only/B-only parts cannot form an acknowledged multipart object");
	assert_eq!(listed.parts().len(), 1);
	assert_eq!(listed.parts()[0].part_number(), Some(1));
}
