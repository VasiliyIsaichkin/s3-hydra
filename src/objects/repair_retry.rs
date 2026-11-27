use time::{OffsetDateTime, format_description::well_known::Rfc2822};

/// Treat Retry-After as a bounded scheduling hint, never as capability evidence.
pub fn after(header: Option<&str>, now: OffsetDateTime) -> i64 {
	let Some(value) = header.filter(|v| v.len() <= 80).map(str::trim) else {
		return 0;
	};

	if let Ok(seconds) = value.parse::<u64>() {
		return seconds.saturating_mul(1000).min(86_400_000) as i64;
	}

	OffsetDateTime::parse(value, &Rfc2822)
		.map(|date| (date - now).whole_milliseconds().clamp(0, 86_400_000) as i64)
		.unwrap_or(0)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn provider_hints_are_bounded_and_date_relative() {
		let now = OffsetDateTime::parse("Wed, 28 Oct 2026 12:00:00 GMT", &Rfc2822).unwrap();
		assert_eq!(after(Some("3"), now), 3000);
		assert_eq!(after(Some("Wed, 28 Oct 2026 12:00:09 GMT"), now), 9000);
		assert_eq!(after(Some("Wed, 28 Oct 2026 11:59:00 GMT"), now), 0);
		assert_eq!(after(Some("18446744073709551615"), now), 86_400_000);
		for value in [None, Some("invalid"), Some("-1"), Some("3\r\nSet-Cookie: bad")] {
			assert_eq!(after(value, now), 0);
		}
	}
}
