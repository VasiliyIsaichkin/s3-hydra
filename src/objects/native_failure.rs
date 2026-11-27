use std::{error::Error, io::ErrorKind};

/// Refusal occurs before an HTTP mutation. A connected reset/timeout stays unknown.
pub fn definitive(error: &(dyn Error + 'static), code: Option<&str>, status: Option<u16>) -> bool {
	if crate::sources::backpressure::before_dispatch(error) {
		return true;
	}
	if status == Some(429) || code == Some("SlowDown") {
		return false;
	}
	if code.is_some() && code != Some("RequestTimeout") && status.is_some_and(|s| (400..500).contains(&s)) {
		return true;
	}
	if matches!(code, Some("NotImplemented" | "UnsupportedOperation")) {
		return true;
	}
	if code.is_some() || status.is_some() {
		return false;
	}
	let mut next = Some(error);
	for _ in 0..32 {
		let Some(error) = next else {
			break;
		};
		if error.downcast_ref::<std::io::Error>().is_some_and(|e| e.kind() == ErrorKind::ConnectionRefused) {
			return true;
		}
		next = error.source();
	}
	false
}
pub fn safe_code<'a>(error: &(dyn Error + 'static), code: Option<&'a str>) -> &'a str {
	if crate::sources::backpressure::before_dispatch(error) {
		return "SourceDispatchDeferred";
	}
	native_code(code)
}
pub fn native_code(code: Option<&str>) -> &str {
	match code {
		Some(
			code @ ("AccessDenied"
			| "InvalidAccessKeyId"
			| "SignatureDoesNotMatch"
			| "PreconditionFailed"
			| "InvalidArgument"
			| "InvalidRequest"
			| "NoSuchUpload"
			| "SlowDown"
			| "NotImplemented"
			| "UnsupportedOperation"),
		) => code,
		None => "ConnectionRefused",
		_ => "NativeRejected",
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	#[test]
	fn upstream_throttle_does_not_prove_a_mutation_was_not_applied() {
		let error = std::io::Error::other("upstream");
		assert!(!definitive(&error, Some("SlowDown"), Some(503)));
		assert!(!definitive(&error, Some("SlowDown"), Some(429)));
	}
	#[test]
	fn controller_rejection_before_dispatch_is_distinct_from_transport_loss() {
		let error = crate::sources::backpressure::BeforeDispatch;
		assert!(definitive(&error, None, None));
		let wrapped = std::io::Error::other(crate::sources::backpressure::BeforeDispatch);
		assert!(definitive(&wrapped, None, None), "local markers must survive std::io::Error boxing");
		assert!(!definitive(&std::io::Error::other("reset after commit"), None, None));
	}
}
