use super::support::*;
use s3_hydra::state::{
	StateError,
	capabilities::{Admission, BucketGuard, Requirement},
};
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn overlapping_guard_error_cannot_be_cleared_by_successful_sibling() {
	let p = pools();
	let b = bucket(&p.foreground).await;
	let s = source(&p.foreground).await;
	evidence(&p.foreground, s).await;
	let mut client = p.foreground.get().await.unwrap();
	let guard = BucketGuard::lock(&mut client, b).await.unwrap();
	guard
		.admit(&Admission {
			binding: Uuid::new_v4(),
			source: s,
			expected_revision: 0,
			config_generation: 0,
			credential_generation: 0,
			event_id: Uuid::new_v4(),
		})
		.await
		.unwrap();
	guard.commit().await.unwrap();

	let mut blocker = p.management.get().await.unwrap();
	let held = blocker.transaction().await.unwrap();
	held.query_one("SELECT id FROM source_connection WHERE id=$1 FOR UPDATE", &[&s]).await.unwrap();
	let observer = p.management.get().await.unwrap();
	let guard = BucketGuard::lock(&mut client, b).await.unwrap();
	let event_id = Uuid::new_v4();
	let requirement = Requirement {
		feature: "range",
		operation: "GetObject",
		evidence: &["functional".to_owned()],
		event_id,
	};
	let other = Admission {
		binding: Uuid::new_v4(),
		source: s,
		expected_revision: 1,
		config_generation: 0,
		credential_generation: 0,
		event_id: Uuid::new_v4(),
	};
	let (first, second) = tokio::join!(guard.require(&requirement), async {
		tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let row = observer.query_one("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE 'SELECT config_generation,credential_id FROM source_connection%')", &[]).await.unwrap();
                if row.get::<_, bool>(0) { break; }
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
		let result = guard.admit(&other).await;
		held.commit().await.unwrap();
		result
	});
	assert!(first.is_ok());
	assert_eq!(second.unwrap_err(), StateError::Conflict);
	assert_eq!(guard.commit().await, Err(StateError::Conflict), "success must not clear sibling failure");
	assert_eq!(
		observer
			.query_one("SELECT count(*) FROM required_capability WHERE bucket_id=$1", &[&b])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
	assert_eq!(
		observer
			.query_one("SELECT count(*) FROM outbox_event WHERE event_id=$1", &[&event_id])
			.await
			.unwrap()
			.get::<_, i64>(0),
		0
	);
}
