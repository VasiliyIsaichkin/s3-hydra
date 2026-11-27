use super::super::{ObjectService, model::unavailable};
use crate::state::database::Pool;
use s3s::S3Result;
use uuid::Uuid;

/// Short, renewable ownership shared by HTTP and background receipt readers.
pub struct Claim {
	pub token: i64,
	attempt: Uuid,
	owner: Uuid,
	pool: Pool,
	renewal: tokio::task::JoinHandle<()>,
}
pub async fn acquire(service: &ObjectService, attempt: Uuid) -> S3Result<Claim> {
	let pool = service.pools.background.clone();
	let owner = Uuid::new_v4();
	let token = pool.get().await.map_err(unavailable)?.query_opt(
		"UPDATE mutation_attempt SET verify_owner=$2,verify_token=verify_token+1,verify_until=clock_timestamp()+interval '15 seconds',verify_after=clock_timestamp()+interval '5 seconds' WHERE id=$1 AND request_phase='publish_dispatched' AND native_result ? 'multipartTransport' AND (verify_until IS NULL OR verify_until<=clock_timestamp()) RETURNING verify_token",
		&[&attempt,&owner]).await.map_err(unavailable)?.ok_or_else(|| s3s::s3_error!(OperationAborted))?.get(0);
	let renew_pool = pool.clone();
	let renewal = tokio::spawn(async move {
		loop {
			tokio::time::sleep(std::time::Duration::from_secs(5)).await;
			let Ok(db) = renew_pool.get().await else {
				break;
			};
			if !db.execute("UPDATE mutation_attempt SET verify_until=clock_timestamp()+interval '15 seconds' WHERE id=$1 AND verify_owner=$2 AND verify_token=$3 AND verify_until>clock_timestamp() AND request_phase='publish_dispatched'", &[&attempt,&owner,&token]).await.is_ok_and(|n| n==1) { break; }
		}
	});
	Ok(Claim {
		token,
		attempt,
		owner,
		pool,
		renewal,
	})
}
impl Drop for Claim {
	fn drop(&mut self) {
		self.renewal.abort();
		let pool = self.pool.clone();
		let attempt = self.attempt;
		let owner = self.owner;
		let token = self.token;
		tokio::spawn(async move {
			if let Ok(db) = pool.get().await {
				let _ = db.execute("UPDATE mutation_attempt SET verify_until=clock_timestamp(),verify_after=clock_timestamp()+interval '1 second' WHERE id=$1 AND verify_owner=$2 AND verify_token=$3", &[&attempt,&owner,&token]).await;
			}
		});
	}
}
