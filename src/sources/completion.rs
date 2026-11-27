//! A Complete response is not successful until its XML has been deserialized.
//! Carry the actual dispatch epoch through the SDK without changing read paths.
use super::{Native, backpressure::Gate};
use aws_sdk_s3::{
	error::{ProvideErrorMetadata, SdkError},
	operation::complete_multipart_upload::{CompleteMultipartUploadError, CompleteMultipartUploadOutput, builders::CompleteMultipartUploadFluentBuilder},
};
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
pub(crate) struct DispatchFeedback(Arc<Mutex<Option<Option<i64>>>>);
impl DispatchFeedback {
	pub(crate) fn dispatched(&self, epoch: Option<i64>) {
		*self.0.lock().expect("completion dispatch epoch") = Some(epoch);
	}
}

fn modeled_status(code: Option<&str>) -> u16 {
	match code {
		Some("AccessDenied" | "InvalidAccessKeyId" | "SignatureDoesNotMatch") => 403,
		Some("BadDigest" | "InvalidDigest" | "InvalidPart" | "InvalidPartOrder" | "EntityTooSmall" | "MalformedXML" | "InvalidRequest" | "InvalidArgument") => {
			400
		}
		Some("NoSuchUpload" | "NoSuchKey" | "NoSuchBucket") => 404,
		Some("PreconditionFailed") => 412,
		Some("NotImplemented" | "UnsupportedOperation") => 501,
		_ => 503,
	}
}

fn safe_code(code: Option<&str>) -> &'static str {
	match code {
		Some("SlowDown") => "SlowDown",
		Some("InternalError") => "InternalError",
		Some("ServiceUnavailable") => "ServiceUnavailable",
		Some("RequestTimeout") => "RequestTimeout",
		_ => "NativeCompleteError",
	}
}

impl Native {
	pub(crate) async fn complete(
		&self,
		request: CompleteMultipartUploadFluentBuilder,
	) -> Result<CompleteMultipartUploadOutput, Box<SdkError<CompleteMultipartUploadError>>> {
		let Some(gate) = &self.backpressure else {
			return request.send().await.map_err(Box::new);
		};
		let dispatch = DispatchFeedback::default();
		let capture = dispatch.clone();
		let result = request.customize().mutate_request(move |r| r.add_extension(capture.clone())).send().await;
		let epoch = *dispatch.0.lock().expect("completion dispatch epoch");
		if let Some(epoch) = epoch {
			complete_feedback(gate, epoch, &result).await;
		}
		result.map_err(Box::new)
	}
}

async fn complete_feedback(gate: &Gate, epoch: Option<i64>, result: &Result<CompleteMultipartUploadOutput, SdkError<CompleteMultipartUploadError>>) {
	match result {
		Ok(value) if value.e_tag.as_deref().is_some_and(|v| !v.is_empty()) => gate.feedback(epoch, Some(200), None).await,
		Ok(_) => gate.modeled_feedback(epoch, 200, 503, None, "MalformedCompleteResponse").await,
		Err(error) if error.raw_response().is_some() => {
			let response = error.raw_response().expect("response checked");
			let status = response.status().as_u16();
			let classification = if (200..300).contains(&status) { modeled_status(error.code()) } else { status };
			gate.modeled_feedback(epoch, status, classification, response.headers().get("retry-after"), safe_code(error.code()))
				.await;
		}
		// Transport failures already supplied feedback in the connector.
		Err(_) => {}
	}
}
