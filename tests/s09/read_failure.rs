use super::{data, support::Fixture, versioned};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

async fn latency(enabled: bool) {
	let origin = url::Url::parse(&std::env::var("HYDRA_STATE_TOXIPROXY").unwrap()).unwrap();
	assert_eq!(origin.host_str(), Some("127.0.0.1"));
	let address = format!("127.0.0.1:{}", origin.port().unwrap());
	let (method, path, body) = if enabled {
		(
			"POST",
			"/proxies/A/toxics",
			r#"{"name":"t09-primary-latency","type":"latency","stream":"downstream","toxicity":1.0,"attributes":{"latency":6000,"jitter":0}}"#,
		)
	} else {
		("DELETE", "/proxies/A/toxics/t09-primary-latency", "")
	};
	let mut stream = tokio::net::TcpStream::connect(&address).await.unwrap();
	stream
		.write_all(
			format!(
				"{method} {path} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
				body.len()
			)
			.as_bytes(),
		)
		.await
		.unwrap();
	let mut response = String::new();
	stream.read_to_string(&mut response).await.unwrap();
	assert!(
		response.starts_with("HTTP/1.1 200") || response.starts_with("HTTP/1.1 204"),
		"owned toxic operation failed"
	);
}

#[tokio::test]
async fn t09_unavailable_primary_does_not_spend_the_read_deadline_on_its_aliases() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = format!("t09-alias-outage-{}", Uuid::new_v4());
	let body = vec![91u8; 65536];
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.content_type("image/jpeg")
		.body(body.clone().into())
		.send()
		.await
		.unwrap();
	tokio::time::timeout(Duration::from_secs(12),async {loop {
		let count=f.state.pool.get().await.unwrap().query_one("SELECT count(*) FROM replica_state r JOIN object_head h ON h.head_revision_id=r.revision_id WHERE h.bucket_id=$1 AND h.key_bytes=$2 AND r.state='verified'",&[&bucket,&key.as_bytes()]).await.unwrap().get::<_,i64>(0);
		if count==2 {break;}tokio::time::sleep(Duration::from_millis(20)).await;
	}}).await.unwrap();
	let revision = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT head_revision_id FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key.as_bytes()],
		)
		.await
		.unwrap()
		.get::<_, Uuid>(0);
	let (aid, a) = &sources[0];
	for _ in 0..2 {
		let native = a
			.client
			.put_object()
			.bucket(&a.descriptor.bucket)
			.key(&key)
			.content_type("image/jpeg")
			.body(body.clone().into())
			.send()
			.await
			.unwrap();
		let verified = a
			.client
			.get_object()
			.bucket(&a.descriptor.bucket)
			.key(&key)
			.version_id(native.version_id().unwrap())
			.send()
			.await
			.unwrap()
			.body
			.collect()
			.await
			.unwrap()
			.into_bytes();
		assert_eq!(verified.as_ref(), body);
		let mut db = f.state.pool.get().await.unwrap();
		let tx = db.transaction().await.unwrap();
		tx.execute(
			"INSERT INTO native_version_alias(id,revision_id,source_id,native_version_id,native_etag) VALUES($1,$2,$3,$4,$5)",
			&[&Uuid::new_v4(), &revision, aid, &native.version_id().unwrap(), &native.e_tag()],
		)
		.await
		.unwrap();
		tx.commit().await.unwrap();
	}
	latency(true).await;
	let result = tokio::time::timeout(Duration::from_secs(8), async {
		sdk.get_object()
			.bucket(bucket.to_string())
			.key(&key)
			.send()
			.await
			.map_err(|_| ())?
			.body
			.collect()
			.await
			.map_err(|_| ())
			.map(|b| b.into_bytes())
	})
	.await;
	let head = tokio::time::timeout(Duration::from_secs(8), sdk.head_object().bucket(bucket.to_string()).key(&key).send()).await;
	latency(false).await;
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(
		result.is_ok() && head.is_ok(),
		"primary aliases consumed the deadline: GET={}, HEAD={}",
		result.is_ok(),
		head.is_ok()
	);
	assert!(head.unwrap().is_ok());
	assert_eq!(result.unwrap().unwrap().as_ref(), body);
}
