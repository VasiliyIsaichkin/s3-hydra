use crate::scenario::Harness;
use futures_util::{StreamExt, poll};
use s3_hydra::{
	objects::{ObjectService, get},
	state::database::Pools,
};
use serde_json::json;
use std::{
	sync::Arc,
	time::{Duration, Instant},
};

pub(crate) async fn service(h: &Harness) -> Arc<ObjectService> {
	let pools = Pools::new(&h.f.config.config.database, h.f.config.postgres_dsn.as_ref().unwrap()).unwrap();
	ObjectService::new(h.f.state.clone(), pools, &h.f.config.config)
}

async fn exact(service: Arc<ObjectService>, plan: &get::ReadPlan) {
	let mut body = get::open(service, plan, false).await.unwrap().unwrap();
	let mut count = 0;
	while let Some(chunk) = body.next().await {
		let chunk = chunk.unwrap();
		assert!(chunk.iter().all(|b| *b == 37));
		count += chunk.len();
	}
	assert_eq!(count, 65536);
}

async fn queued_mutations(h: &Harness, s: Arc<ObjectService>, key: &str, memory: usize) {
	let before = h.count(key, "operation").await;
	let request = s3s::S3Request {
		input: s3s::dto::PutObjectInput {
			bucket: h.bucket.to_string(),
			key: key.into(),
			content_length: Some(0),
			..Default::default()
		},
		method: hyper::Method::PUT,
		uri: hyper::Uri::from_static("/"),
		headers: Default::default(),
		extensions: Default::default(),
		credentials: None,
		region: None,
		service: None,
		trailing_headers: None,
	};
	let mut put = Box::pin(s3_hydra::objects::put::put(s.clone(), request, h.bucket));
	assert!(
		tokio::time::timeout(Duration::from_secs(1), &mut put).await.is_err(),
		"PUT must wait for a transient full request budget before mutation"
	);
	assert_eq!(s.memory.available_permits(), memory);
	let mut held = Vec::new();
	for _ in 0..h.f.config.config.database.pool.foreground {
		held.push(tokio::time::timeout(Duration::from_secs(1), s.pools.foreground.get()).await.unwrap().unwrap());
	}
	drop(held);
	drop(put);
	let mut delete = Box::pin(s3_hydra::objects::delete::delete(
		s.clone(),
		h.bucket,
		s3s::dto::DeleteObjectInput {
			bucket: h.bucket.to_string(),
			key: key.into(),
			..Default::default()
		},
		None,
	));
	assert!(
		tokio::time::timeout(Duration::from_secs(1), &mut delete).await.is_err(),
		"DELETE must wait for a transient full request budget before mutation"
	);
	assert_eq!(s.memory.available_permits(), memory);
	drop(delete);
	assert_eq!(h.count(key, "operation").await, before, "cancelled waiters must not create mutation intents");
}

#[tokio::test]
async fn t10_res_01_hard_pools_body_slots_and_background_isolation() {
	let h = Harness::new(2).await;
	let key = "s10-hard-budgets";
	h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(key)
		.body(vec![37; 65536].into())
		.send()
		.await
		.unwrap();
	h.wait_copies(key, 2).await;
	let s = service(&h).await;
	let bg = s.background();
	let plan = get::plan(&s, h.bucket, key, None).await.unwrap();
	let original = s.memory.available_permits();
	let requests = s.requests.available_permits();
	let body = s.memory.clone().try_acquire_many_owned(original as u32).unwrap();
	let before = Instant::now();
	let rejected = get::open(s.clone(), &plan, false).await;
	assert!(rejected.is_err());
	assert!(before.elapsed() >= Duration::from_secs(5) && before.elapsed() < Duration::from_secs(8));
	assert_eq!(s.memory.available_permits(), 0);
	assert_eq!(s.requests.available_permits(), requests);
	exact(bg.clone(), &plan).await;
	drop(body);
	exact(s.clone(), &plan).await;
	let slots = s.requests.clone().try_acquire_many_owned(requests as u32).unwrap();
	let mut waiting = Box::pin(get::open(s.clone(), &plan, false));
	assert!(poll!(&mut waiting).is_pending());
	assert_eq!(s.memory.available_permits(), original, "queued request must not retain body credits");
	exact(bg.clone(), &plan).await;
	drop(waiting);
	assert_eq!(s.requests.available_permits(), 0);
	let mut queued = (0..requests * 2).map(|_| Box::pin(get::open(s.clone(), &plan, false))).collect::<Vec<_>>();
	for waiter in &mut queued {
		assert!(poll!(waiter.as_mut()).is_pending());
	}
	let excess_started = Instant::now();
	assert!(get::open(s.clone(), &plan, false).await.is_err());
	assert!(
		excess_started.elapsed() < Duration::from_secs(1),
		"full metadata queue must reject rather than grow"
	);
	assert_eq!(s.memory.available_permits(), original);
	drop(queued);
	queued_mutations(&h, s.clone(), key, original).await;
	crate::queued_mutations::batch_immediate(&h, s.clone(), key).await;
	drop(slots);
	crate::queued_mutations::revoke(&h, s.clone()).await;
	crate::queued_mutations::copy_no_wait(&h, s.clone(), key).await;
	exact(s.clone(), &plan).await;
	let mut held = Vec::new();
	for _ in 0..h.f.config.config.database.pool.foreground {
		held.push(s.pools.foreground.get().await.unwrap());
	}
	let before = Instant::now();
	assert!(get::plan(&s, h.bucket, key, None).await.is_err());
	assert!(before.elapsed() >= Duration::from_secs(5) && before.elapsed() < Duration::from_secs(8));
	exact(bg.clone(), &plan).await;
	drop(held);
	let background = bg.memory.clone().try_acquire_many_owned(bg.memory.available_permits() as u32).unwrap();
	let background_slots = bg.requests.clone().try_acquire_many_owned(bg.requests.available_permits() as u32).unwrap();
	assert!(get::open(bg.clone(), &plan, false).await.is_err(), "background must not use foreground queue");
	exact(s.clone(), &plan).await;
	drop((background, background_slots));
	assert_eq!(s.memory.available_permits(), original);
	assert_eq!(s.requests.available_permits(), requests);
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":(["body","request","pg","background"].map(|v|json!({"id":format!("T10-RES-01:{v}"),"pass":true,"bodyLimit":original,"slots":requests,"nativeBytesOracle":true,"backgroundIndependent":true})))})
	);
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-RES-03:queued-reads","pass":true,"activeLimit":requests,"metadataQueueLimit":requests*2,"excessRejected":true,"bodyCreditsWhileQueued":0,"cancelledWaitersReturned":true}]})
	);
	for (_, native) in &h.sources {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
	}
	h.f.stop().await;
}

#[tokio::test]
async fn t10_res_02_consumer_drop_returns_exact_body_and_request_credits() {
	let h = Harness::new(2).await;
	let key = "s10-consumer-drop";
	h.clients[0]
		.put_object()
		.bucket(h.bucket.to_string())
		.key(key)
		.body(vec![37; 65536].into())
		.send()
		.await
		.unwrap();
	h.wait_copies(key, 2).await;
	let s = service(&h).await;
	let plan = get::plan(&s, h.bucket, key, None).await.unwrap();
	let (memory, slots) = (s.memory.available_permits(), s.requests.available_permits());
	for _ in 0..32 {
		let body = get::open(s.clone(), &plan, false).await.unwrap().unwrap();
		assert_eq!(s.memory.available_permits(), memory - 131072);
		assert_eq!(s.requests.available_permits(), slots - 1);
		drop(body);
		assert_eq!(s.memory.available_permits(), memory);
		assert_eq!(s.requests.available_permits(), slots);
	}
	exact(s.clone(), &plan).await;
	println!(
		"p10_evidence: {}",
		json!({"pass":true,"variants":[{"id":"T10-RES-02:consumer-drop","pass":true,"iterations":32,"memoryRecovered":memory,"requestSlotsRecovered":slots}]})
	);
	for (_, native) in &h.sources {
		native.client.delete_object().bucket(&native.descriptor.bucket).key(key).send().await.unwrap();
	}
	h.f.stop().await;
}
