pub mod backpressure;
mod checksum_control;
pub mod cleanup;
mod complete_condition;
mod completion;
mod delete_basic;
pub mod journal;
mod multipart;
mod multipart_checksum;
mod null_delete;
pub(crate) mod observation;
pub(crate) mod stream_body;
pub use multipart::copy_condition_state;
pub mod policies;
pub mod probe;
mod put_condition;
pub mod recovery;
pub mod service;
mod snapshot;
mod version_history;
use aws_sdk_s3::{
	Client,
	config::{BehaviorVersion, Credentials, Region, RequestChecksumCalculation, ResponseChecksumValidation, retry::RetryConfig, timeout::TimeoutConfig},
};
use aws_smithy_http_client::{
	Builder,
	tls::{Provider, TlsContext, TrustStore, rustls_provider::CryptoMode},
};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Clone, Deserialize, Serialize)]
pub struct Descriptor {
	pub endpoint: String,
	pub bucket: String,
	pub region: String,
	pub path_style: bool,
}
impl Descriptor {
	pub(crate) fn tls_origin(&self) -> Option<String> {
		https_origin(&url::Url::parse(&self.endpoint).ok()?)
	}
}

/// S3 connections and the management origin require HTTPS.
pub(crate) fn https_origin(url: &url::Url) -> Option<String> {
	if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some() {
		return None;
	}
	let host = url.host_str()?;
	Some(match url.port() {
		Some(port) => format!("https://{host}:{port}"),
		None => format!("https://{host}"),
	})
}
#[derive(Debug, thiserror::Error)]
#[error("source operation: {code} ({state})")]
pub struct Error {
	pub code: String,
	pub state: &'static str,
}
pub type Result<T> = std::result::Result<T, Error>;
impl Error {
	pub(crate) fn request(error: &(dyn std::error::Error + 'static), code: Option<&str>) -> Self {
		if backpressure::before_dispatch(error) {
			Self::local("SourceDispatchDeferred")
		} else {
			Self::native(code)
		}
	}
	pub fn local(code: &str) -> Self {
		Self {
			code: code.into(),
			state: "unknown",
		}
	}
	pub fn native(code: Option<&str>) -> Self {
		let raw = code.unwrap_or("TransportIndeterminate");
		// Provider message/URL/credentials never reach diagnostics.
		let code = if raw.len() <= 80 && raw.bytes().all(|c| c.is_ascii_alphanumeric()) {
			raw
		} else {
			"NativeError"
		};
		Self {
			code: code.into(),
			state: match code {
				"AccessDenied" | "InvalidAccessKeyId" | "SignatureDoesNotMatch" => "forbidden",
				"NotImplemented" | "UnsupportedOperation" => "unsupported",
				_ => "unknown",
			},
		}
	}
}
impl From<tokio_postgres::Error> for Error {
	fn from(_: tokio_postgres::Error) -> Self {
		Self::local("JournalUnavailable")
	}
}
pub struct Native {
	pub client: Client,
	reader: Client,
	pub descriptor: Descriptor,
	backpressure: Option<std::sync::Arc<backpressure::Gate>>,
}
impl Native {
	pub(crate) fn controlled(mut self, gate: std::sync::Arc<backpressure::Gate>) -> Self {
		self.backpressure = Some(gate.clone());
		let http = self.client.config().http_client().expect("explicit native HTTP client");
		self.reader = Client::from_conf(
			self.client
				.config()
				.to_builder()
				.http_client(backpressure::http::client(http.clone(), gate.clone(), false))
				.build(),
		);
		self.client = Client::from_conf(
			self.client
				.config()
				.to_builder()
				.http_client(backpressure::http::client(http, gate, true))
				.build(),
		);
		self
	}
	pub(crate) fn reader(&self) -> &Client {
		&self.reader
	}
	pub(crate) fn checksum_client(&self) -> Client {
		Client::from_conf(
			self.client
				.config()
				.to_builder()
				.request_checksum_calculation(RequestChecksumCalculation::WhenSupported)
				.build(),
		)
	}
	pub fn new(d: &Descriptor, access: &str, secret: SecretString, ca: Option<&[u8]>) -> Result<Self> {
		Self::with_timeouts(
			d,
			access,
			secret,
			ca,
			TimeoutConfig::builder()
				.operation_timeout(Duration::from_secs(30))
				.connect_timeout(Duration::from_secs(5))
				.build(),
		)
	}
	pub fn new_data(d: &Descriptor, access: &str, secret: SecretString, ca: Option<&[u8]>) -> Result<Self> {
		Self::with_timeouts(
			d,
			access,
			secret,
			ca,
			TimeoutConfig::builder()
				.operation_timeout(Duration::from_secs(21600))
				.connect_timeout(Duration::from_secs(5))
				.read_timeout(Duration::from_secs(15))
				.build(),
		)
	}
	fn with_timeouts(d: &Descriptor, access: &str, secret: SecretString, ca: Option<&[u8]>, timeouts: TimeoutConfig) -> Result<Self> {
		let url = url::Url::parse(&d.endpoint).map_err(|_| Error::local("InvalidEndpoint"))?;
		if url.scheme() != "https"
			|| url.host_str().is_none()
			|| !url.username().is_empty()
			|| url.password().is_some()
			|| url.query().is_some()
			|| url.fragment().is_some()
			|| url.path() != "/"
			|| d.bucket.is_empty()
			|| d.region.is_empty()
			|| access.is_empty()
			|| secret.expose_secret().is_empty()
		{
			return Err(Error::local("InvalidConfiguration"));
		}
		let trust = ca.map_or_else(TrustStore::default, |pem| TrustStore::empty().with_pem_certificate(pem));
		let http = Builder::new()
			.tls_provider(Provider::Rustls(CryptoMode::Ring))
			.tls_context(
				TlsContext::builder()
					.with_trust_store(trust)
					.build()
					.map_err(|_| Error::local("TlsConfiguration"))?,
			)
			.build_https();
		let config = aws_sdk_s3::Config::builder()
			.behavior_version(BehaviorVersion::latest())
			.endpoint_url(&d.endpoint)
			.region(Region::new(d.region.clone()))
			.credentials_provider(Credentials::new(access, secret.expose_secret(), None, None, "configured"))
			.force_path_style(d.path_style)
			.http_client(http)
			.retry_config(RetryConfig::standard().with_max_attempts(1))
			.timeout_config(timeouts)
			.request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
			.response_checksum_validation(ResponseChecksumValidation::WhenRequired)
			.build();
		let client = Client::from_conf(config);
		Ok(Self {
			reader: client.clone(),
			client,
			descriptor: d.clone(),
			backpressure: None,
		})
	}
}
pub mod apply;
