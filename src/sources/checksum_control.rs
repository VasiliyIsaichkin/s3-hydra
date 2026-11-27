use aws_sdk_s3::{
	config::{ConfigBag, Intercept, RuntimeComponents, interceptors::BeforeTransmitInterceptorContextMut},
	primitives::ByteStream,
};
use bytes::Bytes;
use http_body_util::BodyExt;
/// Diagnostic negative control: change decoded payload bytes AFTER SDK checksum
/// calculation. UNSIGNED streaming payload keeps its original valid SigV4 auth.
#[derive(Debug)]
pub struct CorruptPayload;
impl Intercept for CorruptPayload {
	fn name(&self) -> &'static str {
		"ChecksumNegativeControl"
	}
	fn modify_before_transmit(
		&self,
		context: &mut BeforeTransmitInterceptorContextMut<'_>,
		_: &RuntimeComponents,
		_: &mut ConfigBag,
	) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
		if context.request().headers().get("x-amz-content-sha256") != Some("STREAMING-UNSIGNED-PAYLOAD-TRAILER") {
			return Err("checksum_control_requires_unsigned_trailer".into());
		}
		let body = std::mem::replace(context.request_mut().body_mut(), ByteStream::from_static(b"").into_inner());
		let mut header = false;
		let mut changed = false;
		let body = body.map_frame(move |frame| {
			frame.map_data(|bytes| {
				if changed || bytes.is_empty() {
					return bytes;
				}
				let start = if header {
					Some(0)
				} else {
					bytes.windows(2).position(|p| p == b"\r\n").map(|p| {
						header = true;
						p + 2
					})
				};
				if let Some(start) = start.filter(|p| *p < bytes.len()) {
					let mut bytes = bytes.to_vec();
					bytes[start] ^= 1;
					changed = true;
					Bytes::from(bytes)
				} else {
					bytes
				}
			})
		});
		*context.request_mut().body_mut() = ByteStream::from_body_1_x(body).into_inner();
		Ok(())
	}
}
