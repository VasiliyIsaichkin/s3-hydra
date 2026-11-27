use super::{data, support::Fixture};
use aws_sdk_s3::{error::ProvideErrorMetadata, types::EncodingType};
use uuid::Uuid;

#[tokio::test]
async fn t08_session_upload_listing_pages_same_key_delimiters_url_encoding_and_zero_limit() {
	Box::pin(listing()).await;
}

async fn listing() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = [data::source(&f, bucket, 0).await, data::source(&f, bucket, 1).await];
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let prefix = format!("t08-pages-{}/", Uuid::new_v4());
	let mut created = Vec::new();
	for suffix in ["alpha", "alpha", "branch/a", "branch/b", "т ест"] {
		let key = format!("{prefix}{suffix}");
		let upload = sdk
			.create_multipart_upload()
			.bucket(bucket.to_string())
			.key(&key)
			.send()
			.await
			.unwrap()
			.upload_id
			.unwrap();
		created.push((key, upload));
	}
	let actual: Result<_, String> = async {
		let mut plain = Vec::new();
		let mut grouped = Vec::new();
		for (delimiter, target) in [(None, &mut plain), (Some("/"), &mut grouped)] {
			let mut key_marker = None;
			let mut upload_marker = None;
			for _ in 0..10 {
				let page = sdk
					.list_multipart_uploads()
					.bucket(bucket.to_string())
					.prefix(&prefix)
					.set_delimiter(delimiter.map(str::to_owned))
					.max_uploads(1)
					.set_key_marker(key_marker)
					.set_upload_id_marker(upload_marker)
					.send()
					.await
					.map_err(|e| e.code().unwrap_or("Transport").to_owned())?;
				for upload in page.uploads() {
					target.push((upload.key().unwrap().to_owned(), upload.upload_id().map(str::to_owned)));
				}
				for common in page.common_prefixes() {
					target.push((common.prefix().unwrap().to_owned(), None));
				}
				if !page.is_truncated().unwrap_or(false) {
					break;
				}
				key_marker = page.next_key_marker().map(str::to_owned);
				upload_marker = page.next_upload_id_marker().map(str::to_owned);
			}
		}
		let encoded = sdk
			.list_multipart_uploads()
			.bucket(bucket.to_string())
			.prefix(format!("{prefix}т"))
			.encoding_type(EncodingType::Url)
			.send()
			.await
			.map_err(|e| e.code().unwrap_or("Transport").to_owned())?;
		let zero = sdk
			.list_multipart_uploads()
			.bucket(bucket.to_string())
			.max_uploads(0)
			.send()
			.await
			.map_err(|e| e.code().unwrap_or("Transport").to_owned())?;
		Ok((
			plain,
			grouped,
			encoded.uploads().first().and_then(|u| u.key()).map(str::to_owned),
			zero.uploads().is_empty() && zero.is_truncated() != Some(true),
		))
	}
	.await;
	for (key, upload) in &created {
		sdk.abort_multipart_upload()
			.bucket(bucket.to_string())
			.key(key)
			.upload_id(upload)
			.send()
			.await
			.unwrap();
	}
	for (_, source) in &sources {
		assert!(
			source
				.client
				.list_multipart_uploads()
				.bucket(&source.descriptor.bucket)
				.prefix(&prefix)
				.send()
				.await
				.unwrap()
				.uploads()
				.is_empty()
		);
	}
	f.stop().await;
	let (plain, grouped, encoded, zero) = actual.expect("multipart listing forms must be implemented");
	assert_eq!(plain, created.iter().map(|(key, id)| (key.clone(), Some(id.clone()))).collect::<Vec<_>>());
	assert_eq!(
		grouped,
		vec![
			(created[0].0.clone(), Some(created[0].1.clone())),
			(created[1].0.clone(), Some(created[1].1.clone())),
			(format!("{prefix}branch/"), None),
			(created[4].0.clone(), Some(created[4].1.clone()))
		]
	);
	assert!(encoded.is_some_and(|key| key.ends_with("%D1%82%20%D0%B5%D1%81%D1%82") && key.contains("%2F")));
	assert!(zero);
}
