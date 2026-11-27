use super::Gate;
use aws_smithy_runtime_api::client::{
	http::{HttpClient, HttpConnector, HttpConnectorFuture, SharedHttpClient, SharedHttpConnector, http_client_fn},
	orchestrator::HttpRequest,
	result::ConnectorError,
};
use std::sync::Arc;

pub(crate) fn client(inner: SharedHttpClient, gate: Arc<Gate>, wait: bool) -> SharedHttpClient {
	http_client_fn(move |settings, components| {
		SharedHttpConnector::new(Controlled {
			inner: inner.http_connector(settings, components),
			gate: gate.clone(),
			wait,
		})
	})
}
#[derive(Debug)]
struct Controlled {
	inner: SharedHttpConnector,
	gate: Arc<Gate>,
	wait: bool,
}
impl HttpConnector for Controlled {
	fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
		let inner = self.inner.clone();
		let gate = self.gate.clone();
		let wait = self.wait;
		HttpConnectorFuture::new(async move {
			let permit = gate.request(wait).await.map_err(|e| ConnectorError::other(Box::new(e), None))?;
			let completion = request.extension::<crate::sources::completion::DispatchFeedback>().cloned();
			let read = request.extension::<crate::sources::observation::Observation>().cloned();
			if let Some(completion) = &completion {
				completion.dispatched(permit.epoch);
			}
			if let Some(read) = &read {
				read.dispatched(permit.epoch);
			}
			let input = request.extension::<crate::sources::stream_body::InputStatus>().cloned();
			let response = inner.call(request).await;
			if input.is_some_and(|s| s.failed()) {
				return response;
			}
			match &response {
				Ok(_) if completion.is_some() || read.is_some() => {}
				Ok(response) => {
					gate.feedback(permit.epoch, Some(response.status().as_u16()), response.headers().get("retry-after"))
						.await
				}
				// A rejected/truncated local request body is not provider feedback.
				// Honor typed user causes when preserved; the explicit input signal
				// above also survives SDK cause erasure. Object outcomes are unchanged.
				Err(error) if !error.is_user() && !super::caused_by::<crate::sources::stream_body::InputFailure>(error) => {
					gate.feedback(permit.epoch, None, None).await
				}
				Err(_) => {}
			}
			response
		})
	}
}
