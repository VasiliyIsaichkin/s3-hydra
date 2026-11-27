use argon2::{
	Algorithm, Argon2, Params, Version,
	password_hash::{PasswordHasher, PasswordVerifier, phc::PasswordHash},
};
use secrecy::{ExposeSecret, SecretString};
use std::sync::{Arc, LazyLock};
use tokio::sync::Semaphore;
static CPU: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(2)));
async fn bounded<T: Send + 'static>(work: impl FnOnce() -> Result<T, &'static str> + Send + 'static) -> Result<T, &'static str> {
	let permit = CPU.clone().try_acquire_owned().map_err(|_| "password_cpu_busy")?;
	tokio::task::spawn_blocking(move || {
		let _permit = permit;
		work()
	})
	.await
	.map_err(|_| "password_hash_failed")?
}
#[derive(Default)]
pub struct Passwords;
impl Passwords {
	pub async fn hash(&self, password: SecretString) -> Result<SecretString, &'static str> {
		bounded(move || {
			let params = Params::new(19456, 2, 1, None).map_err(|_| "password_hash_failed")?;
			Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
				.hash_password(password.expose_secret().as_bytes())
				.map(|hash| SecretString::from(hash.to_string()))
				.map_err(|_| "password_hash_failed")
		})
		.await
	}
	pub async fn verify(&self, password: SecretString, hash: SecretString) -> Result<bool, &'static str> {
		bounded(move || {
			let hash = PasswordHash::new(hash.expose_secret()).map_err(|_| "password_hash_failed")?;
			Ok(Argon2::default().verify_password(password.expose_secret().as_bytes(), &hash).is_ok())
		})
		.await
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::sync::atomic::{AtomicUsize, Ordering};
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn cpu_budget_holds_two_workers_and_rejects_excess_without_queue() {
		let active = Arc::new(AtomicUsize::new(0));
		let peak = Arc::new(AtomicUsize::new(0));
		let (started_tx, mut started_rx) = tokio::sync::mpsc::channel(2);
		let mut workers = vec![];
		let mut release = vec![];
		for _ in 0..2 {
			let (tx, rx) = std::sync::mpsc::channel();
			release.push(tx);
			let (active, peak, started) = (active.clone(), peak.clone(), started_tx.clone());
			workers.push(tokio::spawn(bounded(move || {
				let n = active.fetch_add(1, Ordering::SeqCst) + 1;
				peak.fetch_max(n, Ordering::SeqCst);
				started.blocking_send(()).unwrap();
				rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
				active.fetch_sub(1, Ordering::SeqCst);
				Ok(())
			})));
		}
		for _ in 0..2 {
			tokio::time::timeout(std::time::Duration::from_secs(5), started_rx.recv())
				.await
				.unwrap()
				.unwrap();
		}
		for _ in 0..14 {
			assert_eq!(Passwords.hash(SecretString::from("bounded-synthetic")).await.err(), Some("password_cpu_busy"));
		}
		assert_eq!(peak.load(Ordering::SeqCst), 2);
		assert_eq!(active.load(Ordering::SeqCst), 2);
		for tx in release {
			tx.send(()).unwrap();
		}
		for worker in workers {
			worker.await.unwrap().unwrap();
		}
		assert_eq!(active.load(Ordering::SeqCst), 0);
		assert!(Passwords.hash(SecretString::from("bounded-synthetic")).await.is_ok());
	}
}
