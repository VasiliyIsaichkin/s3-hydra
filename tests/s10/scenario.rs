use crate::{data, support::Fixture};
use aws_sdk_s3::{
	Client,
	error::ProvideErrorMetadata,
	types::{CompletedMultipartUpload, CompletedPart},
};
use s3_hydra::sources::Native;
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

pub struct Harness {
	pub f: Fixture,
	pub bucket: Uuid,
	pub sources: Vec<(Uuid, Native)>,
	pub clients: Vec<Client>,
	pub manifest: Value,
	pub keys: Value,
}

#[derive(Clone)]
pub struct Mutation {
	pub kind: &'static str,
	pub key: String,
	pub upload: Option<String>,
	pub parts: Option<CompletedMultipartUpload>,
	pub bytes: Vec<u8>,
}

impl Mutation {
	pub fn method(&self) -> &'static str {
		match self.kind {
			"put" => "PUT",
			"delete" => "DELETE",
			_ => "POST",
		}
	}
	pub async fn send(&self, sdk: &Client, bucket: Uuid) -> Result<Value, String> {
		match self.kind {
			"put" => sdk
				.put_object()
				.bucket(bucket.to_string())
				.key(&self.key)
				.body(self.bytes.clone().into())
				.send()
				.await
				.map(|r| json!({"etag":r.e_tag(),"version":r.version_id()}))
				.map_err(|e| e.code().unwrap_or("Transport").to_owned()),
			"delete" => sdk
				.delete_object()
				.bucket(bucket.to_string())
				.key(&self.key)
				.send()
				.await
				.map(|r| json!({"version":r.version_id(),"deleteMarker":r.delete_marker()}))
				.map_err(|e| e.code().unwrap_or("Transport").to_owned()),
			_ => sdk
				.complete_multipart_upload()
				.bucket(bucket.to_string())
				.key(&self.key)
				.upload_id(self.upload.as_ref().unwrap())
				.multipart_upload(self.parts.clone().unwrap())
				.send()
				.await
				.map(|r| json!({"etag":r.e_tag(),"version":r.version_id()}))
				.map_err(|e| e.code().unwrap_or("Transport").to_owned()),
		}
	}
}

impl Harness {
	pub async fn new(copies: usize) -> Self {
		let f = Fixture::new().await;
		let bucket = f.bucket().await;
		let mut sources = Vec::new();
		for route in 0..copies {
			sources.push(data::source(&f, bucket, route).await);
		}
		let keys = data::own_key(&f, bucket, "read_write").await;
		let manifest: Value = serde_json::from_slice(&std::fs::read(std::env::var("HYDRA_DATA_TEST_MANIFEST").unwrap()).unwrap()).unwrap();
		let clients = manifest["ports"]["hydra"]
			.as_array()
			.unwrap()
			.iter()
			.map(|p| {
				data::client(
					format!("127.0.0.1:{}", p["s3"].as_u64().unwrap()).parse().unwrap(),
					keys["sensitive"]["accessKeyId"].as_str().unwrap(),
					keys["sensitive"]["secretAccessKey"].as_str().unwrap(),
				)
			})
			.collect();
		Self {
			f,
			bucket,
			sources,
			clients,
			manifest,
			keys,
		}
	}
	pub fn front(&self, owner: usize) -> Client {
		// The test clients already have credentials internally; cloning their config does not expose them.
		Client::from_conf(
			self.clients[owner]
				.config()
				.to_builder()
				.endpoint_url(format!(
					"http://127.0.0.1:{}",
					self.manifest["ports"]["hydra"][owner]["frontS3"].as_u64().unwrap()
				))
				.build(),
		)
	}
	pub async fn multipart_controls(&self) {
		for (id, native) in &self.sources {
			let journal = s3_hydra::sources::journal::Journal::start(self.f.state.pool.clone(), *id, 0, 0).await.unwrap();
			let mut probe = s3_hydra::sources::probe::Probe {
				native,
				journal: &journal,
				evidence: Vec::new(),
			};
			let controls = probe.multipart("unused").await;
			let cleaned = probe.cleanup().await;
			controls.unwrap();
			cleaned.unwrap();
		}
	}
	pub async fn target(&self, owner: usize, kind: &'static str) -> Mutation {
		let key = format!("s10-crash-{}", Uuid::new_v4());
		self.clients[owner]
			.put_object()
			.bucket(self.bucket.to_string())
			.key(&key)
			.body(b"previous-crash-object".to_vec().into())
			.send()
			.await
			.unwrap();
		self.wait_copies(&key, self.sources.len() as i64).await;
		let mut target = Mutation {
			kind,
			key,
			upload: None,
			parts: None,
			bytes: b"next-crash-object".to_vec(),
		};
		if kind == "complete" {
			target.bytes = vec![37; 1048576];
			let upload = self.clients[owner]
				.create_multipart_upload()
				.bucket(self.bucket.to_string())
				.key(&target.key)
				.send()
				.await
				.unwrap()
				.upload_id
				.unwrap();
			let part = self.clients[owner]
				.upload_part()
				.bucket(self.bucket.to_string())
				.key(&target.key)
				.upload_id(&upload)
				.part_number(1)
				.body(target.bytes.clone().into())
				.send()
				.await
				.unwrap();
			target.parts = Some(
				CompletedMultipartUpload::builder()
					.parts(CompletedPart::builder().part_number(1).e_tag(part.e_tag().unwrap()).build())
					.build(),
			);
			target.upload = Some(upload);
		}
		target
	}
	pub async fn wait_copies(&self, key: &str, expected: i64) {
		tokio::time::timeout(Duration::from_secs(20), async { loop {
			let n: i64 = self.f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&self.bucket,&key.as_bytes()]).await.unwrap().get(0);
			if n == expected { break; } tokio::time::sleep(Duration::from_millis(20)).await;
		}}).await.unwrap();
	}
	pub async fn operation(&self, key: &str) -> Option<Uuid> {
		self.f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_opt(
				"SELECT id FROM operation WHERE bucket_id=$1 AND key_bytes=$2 ORDER BY created_at DESC,id DESC LIMIT 1 OFFSET 0",
				&[&self.bucket, &key.as_bytes()],
			)
			.await
			.unwrap()
			.map(|r| r.get(0))
	}
	pub async fn count(&self, key: &str, table: &str) -> i64 {
		assert!(matches!(table, "operation" | "object_revision"));
		self.f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				&format!("SELECT count(*) FROM {table} WHERE bucket_id=$1 AND key_bytes=$2"),
				&[&self.bucket, &key.as_bytes()],
			)
			.await
			.unwrap()
			.get(0)
	}
	pub async fn independent(&self, owner: usize) {
		let key = format!("s10-independent-{}", Uuid::new_v4());
		let sdk = &self.clients[1 - owner];
		tokio::time::timeout(
			Duration::from_secs(3),
			sdk.put_object()
				.bucket(self.bucket.to_string())
				.key(&key)
				.body(b"independent-progress".to_vec().into())
				.send(),
		)
		.await
		.unwrap()
		.unwrap();
		sdk.delete_object().bucket(self.bucket.to_string()).key(key).send().await.unwrap();
	}
	pub async fn cleanup_target(&self, target: &Mutation) {
		for (_, native) in &self.sources {
			// Only exact IDs learned by this owned test are cleaned. The unknown PG outcome is retained.
			let list = native
				.client
				.list_multipart_uploads()
				.bucket(&native.descriptor.bucket)
				.prefix(&target.key)
				.send()
				.await
				.unwrap();
			for upload in list.uploads().iter().filter(|u| u.key() == Some(target.key.as_str())) {
				native
					.client
					.abort_multipart_upload()
					.bucket(&native.descriptor.bucket)
					.key(&target.key)
					.upload_id(upload.upload_id().unwrap())
					.send()
					.await
					.unwrap();
			}
			native
				.client
				.delete_object()
				.bucket(&native.descriptor.bucket)
				.key(&target.key)
				.send()
				.await
				.unwrap();
		}
	}
}
