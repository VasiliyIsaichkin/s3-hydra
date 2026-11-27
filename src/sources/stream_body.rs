use bytes::Bytes;
use hyper::body::{Body, Frame, SizeHint};
use std::{
	pin::Pin,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	task::{Context, Poll},
};

#[derive(Clone, Default)]
pub(crate) struct InputStatus(Arc<AtomicBool>);
impl InputStatus {
	pub(crate) fn failed(&self) -> bool {
		self.0.load(Ordering::Acquire)
	}
}

/// Preserve producer feedback outside SDK error wrappers. This adds no body
/// buffer and forwards frames, size hints and end-of-stream unchanged.
pub(crate) struct InputBody<B> {
	inner: Pin<Box<B>>,
	status: InputStatus,
}
impl<B> InputBody<B> {
	pub(crate) fn new(inner: B, status: InputStatus) -> Self {
		Self {
			inner: Box::pin(inner),
			status,
		}
	}
}
impl<B: Body<Data = Bytes>> Body for InputBody<B> {
	type Data = Bytes;
	type Error = B::Error;
	fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		let state = self.get_mut();
		let frame = state.inner.as_mut().poll_frame(cx);
		if matches!(&frame, Poll::Ready(Some(Err(_)))) {
			state.status.0.store(true, Ordering::Release);
		}
		frame
	}
	fn size_hint(&self) -> SizeHint {
		self.inner.size_hint()
	}
	fn is_end_stream(&self) -> bool {
		self.inner.is_end_stream()
	}
}

/// A locally stopped producer is not evidence of an unhealthy S3 endpoint.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct InputFailure(&'static str);
pub(crate) fn input_error(reason: &'static str) -> std::io::Error {
	std::io::Error::other(InputFailure(reason))
}

/// SDK aws-chunked needs the decoded body's exact size, not just a header.
pub(crate) struct SizedBody<B> {
	inner: Pin<Box<B>>,
	remaining: u64,
}
impl<B> SizedBody<B> {
	pub fn new(inner: B, length: u64) -> Self {
		Self {
			inner: Box::pin(inner),
			remaining: length,
		}
	}
}
impl<B: Body<Data = Bytes>> Body for SizedBody<B> {
	type Data = Bytes;
	type Error = B::Error;
	fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		let state = self.get_mut();
		let result = state.inner.as_mut().poll_frame(cx);
		if let Poll::Ready(Some(Ok(frame))) = &result
			&& let Some(data) = frame.data_ref()
		{
			state.remaining = state.remaining.saturating_sub(data.len() as u64);
		}
		result
	}
	fn size_hint(&self) -> SizeHint {
		SizeHint::with_exact(self.remaining)
	}
	fn is_end_stream(&self) -> bool {
		self.remaining == 0 && self.inner.is_end_stream()
	}
}
