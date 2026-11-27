use super::{
	data::{lb_client, own_key, source},
	support::Fixture,
};
use s3_hydra::{
	objects::{ObjectService, get},
	state::database::Pools,
};
use uuid::Uuid;

#[tokio::test]
async fn t06_budgets_cancelled_reads_release_credits_and_background_is_separate() {
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let (_, a) = source(&f, bucket, 0).await;
	let (_, b) = source(&f, bucket, 1).await;
	let keys = own_key(&f, bucket, "read_write").await;
	let sdk = lb_client(&f, &keys, bucket);
	let key = format!("t06-budget-{}", Uuid::new_v4());
	sdk.put_object()
		.bucket(bucket.to_string())
		.key(&key)
		.body(vec![31u8; 65536].into())
		.send()
		.await
		.unwrap();
	let pools = Pools::new(&f.config.config.database, f.config.postgres_dsn.as_ref().unwrap()).unwrap();
	let service = ObjectService::new(f.state.clone(), pools, &f.config.config);
	let before = service.memory.available_permits();
	let slots = service.requests.available_permits();
	let plan = get::plan(&service, bucket, &key, None).await.unwrap();
	let background = service.background();
	let held_background = background.memory.clone().acquire_many_owned(background.memory_bytes as u32).await.unwrap();
	let body = get::open(service.clone(), &plan, false).await.unwrap();
	assert_eq!(
		service.memory.available_permits(),
		before - 2 * 65536,
		"a small read reserves two size-bounded buffers"
	);
	assert_eq!(service.requests.available_permits(), slots - 1);
	drop(body);
	assert_eq!(
		service.memory.available_permits(),
		before,
		"dropping a partially consumed read must return body credits"
	);
	assert_eq!(service.requests.available_permits(), slots);
	let held_slots = service.requests.clone().acquire_many_owned(slots as u32).await.unwrap();
	assert_eq!(get::open(service.clone(), &plan, false).await.unwrap_err().code().as_str(), "SlowDown");
	assert_eq!(service.memory.available_permits(), before, "rejected reads must not reserve memory");
	drop(held_slots);
	drop(held_background);
	let body = get::open(service.clone(), &plan, false).await.unwrap();
	drop(body);
	for native in [&a, &b] {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(&key).send().await.unwrap();
	}
	f.stop().await;
}
