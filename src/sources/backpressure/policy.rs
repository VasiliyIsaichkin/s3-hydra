use time::{OffsetDateTime, format_description::well_known::Rfc2822};

pub(super) fn retry_after(value: Option<&str>, now: OffsetDateTime) -> i64 {
	let Some(value) = value.filter(|v| v.len() <= 80).map(str::trim) else {
		return 0;
	};
	if let Ok(seconds) = value.parse::<u64>() {
		return seconds.saturating_mul(1000).min(86_400_000) as i64;
	}
	OffsetDateTime::parse(value, &Rfc2822)
		.map(|date| (date - now).whole_milliseconds().clamp(0, 86_400_000) as i64)
		.unwrap_or(0)
}

pub(super) fn failure(status: Option<u16>) -> bool {
	matches!(status, None | Some(429 | 500 | 502 | 503 | 504))
}
pub(super) fn responsive(status: Option<u16>) -> bool {
	status.is_some_and(|s| (200..400).contains(&s) || matches!(s, 404 | 412))
}

#[cfg(test)]
mod tests {
	use super::*;
	#[test]
	fn transient_feedback_never_treats_permissions_or_unsupported_as_throttle() {
		for status in [None, Some(429), Some(500), Some(502), Some(503), Some(504)] {
			assert!(failure(status));
		}
		for status in [200, 204, 304, 400, 403, 404, 412, 501] {
			assert!(!failure(Some(status)));
		}
		for status in [200, 204, 304, 404, 412] {
			assert!(responsive(Some(status)));
		}
		for status in [None, Some(400), Some(403), Some(429), Some(500), Some(501), Some(503)] {
			assert!(!responsive(status));
		}
		let now = OffsetDateTime::parse("Fri, 30 Oct 2026 08:00:00 GMT", &Rfc2822).unwrap();
		assert_eq!(retry_after(Some("3"), now), 3000);
		assert_eq!(retry_after(Some("Fri, 30 Oct 2026 08:00:09 GMT"), now), 9000);
		for value in [None, Some("bad"), Some("-3"), Some("Thu, 29 Oct 2026 08:00:09 GMT")] {
			assert_eq!(retry_after(value, now), 0);
		}
		assert_eq!(retry_after(Some("18446744073709551615"), now), 86_400_000);
	}
}
