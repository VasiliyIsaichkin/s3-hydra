use super::Feedback;
use std::{future::Future, sync::Mutex};

#[derive(Default)]
pub(super) struct Pending {
	value: Mutex<Option<Feedback>>,
	serial: tokio::sync::Mutex<()>,
}
impl Pending {
	pub fn get(&self) -> Option<Feedback> {
		self.value.lock().expect("backpressure feedback").clone()
	}
	pub fn set(&self, feedback: Feedback) {
		*self.value.lock().expect("backpressure feedback") = Some(feedback);
	}
	pub async fn persist<F: Future<Output = Result<(), ()>>>(&self, feedback: &Feedback, write: impl FnOnce() -> F) -> Result<(), ()> {
		// The connector and refresh may both own a clone of this feedback.
		// Check its ID after the in-flight writer has finished, before SQL.
		let _serial = self.serial.lock().await;
		if self.get().as_ref().is_none_or(|p| p.id != feedback.id) {
			return Ok(());
		}
		write().await?;
		let mut pending = self.value.lock().expect("backpressure feedback");
		if pending.as_ref().is_some_and(|p| p.id == feedback.id) {
			*pending = None;
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use futures_util::poll;
	use std::sync::atomic::{AtomicUsize, Ordering};
	fn feedback() -> Feedback {
		Feedback {
			id: uuid::Uuid::new_v4(),
			status: 503,
			hint: 3000,
			jitter: 0,
			code: None,
		}
	}
	#[tokio::test]
	async fn refresh_does_not_write_the_same_successfully_persisted_feedback_twice() {
		let pending = Pending::default();
		let feedback = feedback();
		pending.set(feedback.clone());
		let release = tokio::sync::Notify::new();
		let calls = AtomicUsize::new(0);
		let mut first = Box::pin(pending.persist(&feedback, || async {
			calls.fetch_add(1, Ordering::SeqCst);
			release.notified().await;
			Ok(())
		}));
		assert!(poll!(&mut first).is_pending());
		assert_eq!(calls.load(Ordering::SeqCst), 1);
		let duplicate = pending.get().unwrap();
		let mut refresh = Box::pin(pending.persist(&duplicate, || async {
			calls.fetch_add(1, Ordering::SeqCst);
			Ok(())
		}));
		assert!(poll!(&mut refresh).is_pending(), "refresh must wait for the in-flight feedback save");
		release.notify_one();
		first.await.unwrap();
		refresh.await.unwrap();
		assert_eq!(calls.load(Ordering::SeqCst), 1);
		assert!(pending.get().is_none());
	}
	#[tokio::test]
	async fn newer_feedback_survives_old_completion_and_failed_save_stays_pending() {
		let pending = Pending::default();
		let old = feedback();
		let new = feedback();
		pending.set(old.clone());
		let release = tokio::sync::Notify::new();
		let mut first = Box::pin(pending.persist(&old, || async {
			release.notified().await;
			Ok(())
		}));
		assert!(poll!(&mut first).is_pending());
		pending.set(new.clone());
		release.notify_one();
		first.await.unwrap();
		assert_eq!(pending.get().unwrap().id, new.id);
		assert!(pending.persist(&new, || async { Err(()) }).await.is_err());
		assert_eq!(pending.get().unwrap().id, new.id);
		pending.persist(&new, || async { Ok(()) }).await.unwrap();
		pending
			.persist(&old, || async { panic!("superseded feedback must not be replayed") })
			.await
			.unwrap();
		assert!(pending.get().is_none());
	}
}
