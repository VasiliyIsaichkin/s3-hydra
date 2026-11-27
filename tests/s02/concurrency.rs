use super::support::*;
use s3_hydra::state::{
	StateError,
	capabilities::{Admission, BucketGuard, Requirement},
	jobs, operations,
};
use std::sync::Arc;
use tokio::sync::Barrier;
use uuid::Uuid;

#[tokio::test]
async fn per_key_competitors_expiry_rejects_old_owner_and_renewal() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let barrier = Arc::new(Barrier::new(3));
	let mut handles = vec![];
	for _ in 0..2 {
		let pool = p.foreground.clone();
		let barrier = barrier.clone();
		handles.push(tokio::spawn(async move {
			let req = request(b, "same-key");
			barrier.wait().await;
			operations::prepare(&pool, &req, 60000).await
		}));
	}
	barrier.wait().await;
	let a = handles.remove(0).await.unwrap();
	let z = handles.remove(0).await.unwrap();
	assert_eq!(usize::from(a.is_ok()) + usize::from(z.is_ok()), 1);
	let old = a.or(z).unwrap();
	expire(&p.foreground, &old).await;
	let newer = operations::prepare(&p.foreground, &request(b, "same-key"), 60000).await.unwrap();
	assert!(newer.token > old.token);
	assert_eq!(operations::renew(&p.foreground, &old, 60000).await.unwrap_err(), StateError::StaleLease);
	assert_eq!(
		operations::commit_metadata(&p.foreground, &old, &decision()).await.unwrap_err(),
		StateError::StaleLease
	);
	operations::renew(&p.foreground, &newer, 60000).await.unwrap();
	operations::commit_metadata(&p.foreground, &newer, &decision()).await.unwrap();
}

#[tokio::test]
async fn jobs_skip_locked_two_owners_retry_and_reclaim() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let source = source(&p.foreground).await;
	let req = request(b, "jobs");
	let lease = operations::prepare(&p.foreground, &req, 60000).await.unwrap();
	let d = decision();
	operations::commit_metadata(&p.foreground, &lease, &d).await.unwrap();
	let client = p.foreground.get().await.unwrap();
	let id = Uuid::new_v4();
	client
		.execute(
			"INSERT INTO repair_job(id,revision_id,destination_source_id,kind) VALUES($1,$2,$3,'repair')",
			&[&id, &d.revision, &source],
		)
		.await
		.unwrap();
	drop(client);
	let mut lock = p.management.get().await.unwrap();
	let tx = lock.transaction().await.unwrap();
	tx.query_one("SELECT id FROM repair_job WHERE id=$1 FOR UPDATE", &[&id]).await.unwrap();
	assert!(jobs::claim(&p.background, Uuid::new_v4(), 60000).await.unwrap().is_none());
	tx.commit().await.unwrap();
	let barrier = Arc::new(Barrier::new(3));
	let mut handles = vec![];
	for _ in 0..2 {
		let pool = p.background.clone();
		let barrier = barrier.clone();
		handles.push(tokio::spawn(async move {
			barrier.wait().await;
			jobs::claim(&pool, Uuid::new_v4(), 60000).await.unwrap()
		}));
	}
	barrier.wait().await;
	let first = handles.remove(0).await.unwrap();
	let second = handles.remove(0).await.unwrap();
	assert_eq!(usize::from(first.is_some()) + usize::from(second.is_some()), 1);
	let old = first.or(second).unwrap();
	lock.execute("UPDATE repair_job SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1", &[&id])
		.await
		.unwrap();
	let fresh = pools();
	let new = jobs::claim(&fresh.background, Uuid::new_v4(), 60000).await.unwrap().unwrap();
	assert_eq!(new.id, id);
	assert_eq!(new.attempt, old.attempt + 1);
	assert!(new.token > old.token);
	assert_eq!(jobs::retry(&p.background, &old, 0).await.unwrap_err(), StateError::StaleLease);
	jobs::retry(&fresh.background, &new, 100).await.unwrap();
	assert!(jobs::claim(&p.background, Uuid::new_v4(), 60000).await.unwrap().is_none());
	lock.execute(
		"UPDATE repair_job SET state='blocked',blocked_reason='P02 has no native worker' WHERE id=$1",
		&[&id],
	)
	.await
	.unwrap();
}

#[tokio::test]
async fn first_use_and_admission_share_guard_in_both_orders() {
	let p = pools();
	for first_use_wins in [true, false] {
		let b = bucket(&p.foreground).await;
		let compatible = source(&p.foreground).await;
		let incompatible = source(&p.foreground).await;
		evidence(&p.foreground, compatible).await;
		let mut c = p.foreground.get().await.unwrap();
		let guard = BucketGuard::lock(&mut c, b).await.unwrap();
		guard
			.admit(&Admission {
				binding: Uuid::new_v4(),
				source: compatible,
				expected_revision: 0,
				config_generation: 0,
				credential_generation: 0,
				event_id: Uuid::new_v4(),
			})
			.await
			.unwrap();
		guard.commit().await.unwrap();
		let guard = BucketGuard::lock(&mut c, b).await.unwrap();
		let required = vec!["functional".to_owned()];
		let barrier = Arc::new(Barrier::new(2));
		let ready = barrier.clone();
		let pool = p.foreground.clone();
		let loser = tokio::spawn(async move {
			let mut client = pool.get().await.unwrap();
			ready.wait().await;
			let guard = BucketGuard::lock(&mut client, b).await.unwrap();
			let result = if first_use_wins {
				guard
					.admit(&Admission {
						binding: Uuid::new_v4(),
						source: incompatible,
						expected_revision: 1,
						config_generation: 0,
						credential_generation: 0,
						event_id: Uuid::new_v4(),
					})
					.await
			} else {
				guard
					.require(&Requirement {
						feature: "range",
						operation: "GetObject",
						evidence: &["functional".to_owned()],
						event_id: Uuid::new_v4(),
					})
					.await
			};
			assert_eq!(result.unwrap_err(), StateError::Capability);
		});
		barrier.wait().await;
		if first_use_wins {
			guard
				.require(&Requirement {
					feature: "range",
					operation: "GetObject",
					evidence: &required,
					event_id: Uuid::new_v4(),
				})
				.await
				.unwrap();
		} else {
			guard
				.admit(&Admission {
					binding: Uuid::new_v4(),
					source: incompatible,
					expected_revision: 1,
					config_generation: 0,
					credential_generation: 0,
					event_id: Uuid::new_v4(),
				})
				.await
				.unwrap();
		}
		// The competing connection cannot pass the row guard until this commit.
		assert!(!loser.is_finished());
		guard.commit().await.unwrap();
		loser.await.unwrap();
		let row = c.query_one("SELECT count(*) FROM required_capability WHERE bucket_id=$1", &[&b]).await.unwrap();
		assert_eq!(row.get::<_, i64>(0), if first_use_wins { 1 } else { 0 });
	}
}
