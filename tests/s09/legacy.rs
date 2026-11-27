use super::support::Fixture;
use uuid::Uuid;

#[tokio::test]
async fn t09_forward_migration_preserves_unique_primary_and_requires_choice_for_ambiguity() {
	let f = Fixture::new().await;
	super::support::lifecycle::control("stop").await;
	let mut owner = f.owner.get().await.unwrap();
	let tx = owner.transaction().await.unwrap();
	let schema = format!("p09_legacy_{}", Uuid::new_v4().simple());
	tx.batch_execute(&format!("CREATE SCHEMA {schema}; SET LOCAL search_path={schema},pg_catalog"))
		.await
		.unwrap();
	for sql in s3_hydra::state::migrations::MIGRATIONS.iter().take(25) {
		tx.batch_execute(sql).await.unwrap();
	}
	let a = Uuid::new_v4();
	let b = Uuid::new_v4();
	for (bucket, priorities) in [(a, vec![0, 1]), (b, vec![0, 0])] {
		tx.execute("INSERT INTO virtual_bucket(id,client_name) VALUES($1,$2)", &[&bucket, &bucket.to_string()])
			.await
			.unwrap();
		for (i, priority) in priorities.into_iter().enumerate() {
			let source = Uuid::new_v4();
			tx.execute("INSERT INTO source_connection(id,endpoint,normalized_endpoint,bucket_name,region,addressing_style) VALUES($1,'https://localhost','https://localhost',$2,'us-east-1','path')",&[&source,&source.to_string()]).await.unwrap();
			tx.execute(
				"INSERT INTO bucket_source(id,bucket_id,source_id,read_priority,applied_state) VALUES($1,$2,$3,$4,'active')",
				&[&Uuid::new_v4(), &bucket, &source, &priority],
			)
			.await
			.unwrap();
			assert!(i < 2);
		}
	}
	tx.batch_execute(s3_hydra::state::migrations::MIGRATIONS[25]).await.unwrap();
	for (bucket, expected) in [(a, 1i64), (b, 0i64)] {
		let n = tx
			.query_one("SELECT count(*) FROM bucket_source WHERE bucket_id=$1 AND read_priority=0", &[&bucket])
			.await
			.unwrap()
			.get::<_, i64>(0);
		assert_eq!(n, expected, "ambiguous migration must not choose a primary by UUID or row order");
	}
	tx.rollback().await.unwrap();
	drop(owner);
	f.stop().await;
}
