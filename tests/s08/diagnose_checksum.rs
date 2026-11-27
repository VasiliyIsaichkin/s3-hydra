use super::{data, support::Fixture};
#[tokio::test]
async fn t08_diagnose_discovers_all_checksum_forms_without_promoting_unknowns() {
	Box::pin(diagnose()).await;
}
async fn diagnose() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (source, _) = data::source(&f, bucket, 0).await;
	let report = s3_hydra::sources::service::diagnose(&f.state, source, None).await.unwrap();
	assert_eq!(report["cleanup"], "clean");
	let count: i64 = f
		.state
		.pool
		.get()
		.await
		.unwrap()
		.query_one(
			"SELECT count(*) FROM capability_evidence WHERE source_id=$1 AND operation='MultipartChecksum' AND evidence_level='functional_positive_negative'",
			&[&source],
		)
		.await
		.unwrap()
		.get(0);
	f.stop().await;
	assert_eq!(count, 12, "regular diagnose must populate all legal algorithm/type forms");
}
