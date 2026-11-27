use super::Native;
use aws_sdk_s3::{
	config::{ConfigBag, Intercept, RuntimeComponents, interceptors::BeforeDeserializationInterceptorContextRef},
	error::{ProvideErrorMetadata, SdkError},
	operation::get_object::{GetObjectError, GetObjectOutput, builders::GetObjectFluentBuilder},
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

/// Bounded response facts only: never request headers, provider messages or signed URLs.
#[derive(Clone, Debug, Default)]
pub struct Observation(Arc<Mutex<Observed>>);
#[derive(Debug, Default)]
struct Observed {
	facts: Value,
	dispatched: Option<Option<i64>>,
}
impl Observation {
	pub fn snapshot(&self) -> Value {
		self.0.lock().map(|v| v.facts.clone()).unwrap_or(Value::Null)
	}
	pub(crate) fn status(&self) -> Option<u16> {
		self.0.lock().ok()?.facts["status"].as_u64()?.try_into().ok()
	}
	pub(crate) fn dispatched(&self, epoch: Option<i64>) {
		self.0.lock().expect("read dispatch epoch").dispatched = Some(epoch);
	}
	fn epoch(&self) -> Option<Option<i64>> {
		self.0.lock().expect("read dispatch epoch").dispatched
	}
}
impl Intercept for Observation {
	fn name(&self) -> &'static str {
		"SourceResponseObservation"
	}
	fn read_before_deserialization(
		&self,
		context: &BeforeDeserializationInterceptorContextRef<'_>,
		_: &RuntimeComponents,
		_: &mut ConfigBag,
	) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
		let response = context.response();
		if let Ok(mut observed) = self.0.lock() {
			observed.facts = json!({"status":response.status().as_u16(),"requestId":response.headers().get("x-amz-request-id"),"contentType":response.headers().get("content-type"),"contentLength":response.headers().get("content-length")});
		}
		Ok(())
	}
}

impl Native {
	pub(crate) async fn read_get(&self, request: GetObjectFluentBuilder, observed: &Observation) -> Result<GetObjectOutput, Box<SdkError<GetObjectError>>> {
		let request = request.customize().interceptor(observed.clone());
		let Some(gate) = &self.backpressure else {
			return request.send().await.map_err(Box::new);
		};
		let dispatch = observed.clone();
		let result = request.mutate_request(move |request| request.add_extension(dispatch.clone())).send().await;
		if let Some(epoch) = observed.epoch() {
			match &result {
				Ok(_) => gate.feedback(epoch, observed.status(), None).await,
				Err(error) => {
					if let Some(response) = error.raw_response() {
						let status = response.status().as_u16();
						let retry = response.headers().get("retry-after");
						let code = match error.code() {
							Some("SlowDown") => Some("SlowDown"),
							Some("InternalError") => Some("InternalError"),
							Some("ServiceUnavailable") => Some("ServiceUnavailable"),
							Some("RequestTimeout") => Some("RequestTimeout"),
							_ => None,
						};
						if let Some(code) = code {
							gate.modeled_feedback(epoch, status, status, retry, code).await;
						} else {
							gate.feedback(epoch, Some(status), retry).await;
						}
					}
					// The connector already recorded genuine transport errors.
				}
			}
		}
		result.map_err(Box::new)
	}
}
