use super::{Result, StateError};
use std::ops::{Deref, DerefMut};
use uuid::Uuid;

/// The client pins its bank; recycling a retired bank waits for every pin.
/// No shared writer or foreground body budget is held by this read pin.
#[derive(Clone)]
pub struct Pool {
	inner: deadpool_postgres::Pool,
	projection: Option<(i64, Uuid, Uuid, i64)>,
}
impl Pool {
	pub(crate) fn new(inner: deadpool_postgres::Pool) -> Self {
		Self { inner, projection: None }
	}
	pub fn for_projection(&self, generation: i64, permit: Uuid, worker: Uuid, token: i64) -> Self {
		Self {
			inner: self.inner.clone(),
			projection: Some((generation, permit, worker, token)),
		}
	}
	pub async fn get(&self) -> Result<Client> {
		let inner = self.inner.get().await.map_err(|_| StateError::Unavailable)?;
		if let Err(error) = inner.batch_execute("SELECT pg_advisory_unlock_all()").await {
			drop(deadpool_postgres::Client::take(inner));
			return Err(error.into());
		}
		let generation = self.projection.map(|v| v.0);
		let permit = self.projection.map(|v| v.1);
		let worker = self.projection.map(|v| v.2);
		let token = self.projection.map(|v| v.3);
		let bound = inner
			.query_one(
				"SELECT p.bank,current_setting('hydra.projection_generation')::bigint FROM hydra.hydra_bind_projection($1,$2,$3,$4) AS p(bank)",
				&[&generation, &permit, &worker, &token],
			)
			.await;
		let (slot, generation) = match bound {
			Ok(row) => (Some(row.get::<_, i16>(0)), Some(row.get::<_, i64>(1))),
			// Migration bootstrap has no binding function yet. Runtime's normal
			// migration/identity checks still refuse an unprepared database.
			Err(error) if self.projection.is_none() && error.code().is_some_and(|code| matches!(code.code(), "42883" | "3F000")) => (None, None),
			Err(error) => {
				drop(deadpool_postgres::Client::take(inner));
				return Err(error.into());
			}
		};
		Ok(Client {
			inner: Some(inner),
			slot,
			generation,
		})
	}
}
impl Deref for Pool {
	type Target = deadpool_postgres::Pool;
	fn deref(&self) -> &Self::Target {
		&self.inner
	}
}

pub struct Client {
	inner: Option<deadpool_postgres::Client>,
	slot: Option<i16>,
	generation: Option<i64>,
}
impl Client {
	pub fn projection_generation(&self) -> Option<i64> {
		self.generation
	}
	/// A dedicated session keeps its bank pin until the physical connection closes.
	pub fn into_owned(mut self) -> deadpool_postgres::ClientWrapper {
		self.slot = None;
		deadpool_postgres::Client::take(self.inner.take().expect("checked-out projection client"))
	}
}
impl Deref for Client {
	type Target = deadpool_postgres::ClientWrapper;
	fn deref(&self) -> &Self::Target {
		self.inner.as_ref().expect("checked-out projection client")
	}
}
impl DerefMut for Client {
	fn deref_mut(&mut self) -> &mut Self::Target {
		self.inner.as_mut().expect("checked-out projection client")
	}
}
impl Drop for Client {
	fn drop(&mut self) {
		let Some(inner) = self.inner.take() else { return };
		let Some(slot) = self.slot else { return };
		if let Ok(runtime) = tokio::runtime::Handle::try_current() {
			runtime.spawn(async move {
				let result = inner
					.query_one("SELECT pg_advisory_unlock_shared($1)", &[&(3_829_910_800i64 + i64::from(slot))])
					.await;
				if !result.is_ok_and(|r| r.get::<_, bool>(0)) {
					drop(deadpool_postgres::Client::take(inner));
				}
			});
		} else {
			// Closing the connection releases its server-side session locks.
			drop(deadpool_postgres::Client::take(inner));
		}
	}
}
