use super::Clock;
use std::sync::Mutex;
use uuid::Uuid;

static LOCAL: Mutex<(i64, u64)> = Mutex::new((0, 0));

pub fn observe(clock: &Clock) {
	if let Ok(mut local) = LOCAL.lock() {
		*local = (*local).max((clock.utc_ms, clock.logical_counter));
	}
}

pub fn next(site: Uuid, action: Uuid, known: Option<&Clock>) -> crate::state::Result<Clock> {
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.map_err(|_| crate::state::StateError::Configuration)?
		.as_millis();
	let now = i64::try_from(now).map_err(|_| crate::state::StateError::Configuration)?;
	let mut local = LOCAL.lock().map_err(|_| crate::state::StateError::Unavailable)?;
	let received = known.map(|v| (v.utc_ms, v.logical_counter)).unwrap_or_default();
	let highest = (*local).max(received);
	let (utc_ms, logical_counter) = if now > highest.0 {
		(now, 0)
	} else {
		(highest.0, highest.1.checked_add(1).ok_or(crate::state::StateError::Configuration)?)
	};
	if logical_counter > i64::MAX as u64 {
		return Err(crate::state::StateError::Configuration);
	}
	*local = (utc_ms, logical_counter);
	Ok(Clock {
		utc_ms,
		logical_counter,
		site_id: site.as_bytes().to_vec(),
		action_id: action.as_bytes().to_vec(),
	})
}
