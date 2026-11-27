use axum::{
	Json,
	http::StatusCode,
	response::{IntoResponse, Response},
};
pub type Result<T> = std::result::Result<T, ApiError>;
#[derive(Debug, thiserror::Error)]
#[error("{code}: запрос отклонён")]
pub struct ApiError {
	pub status: u16,
	pub code: &'static str,
	pub reason: Option<String>,
	pub details: Vec<serde_json::Value>,
	retry_after: Option<u16>,
}
impl ApiError {
	pub const fn new(status: u16, code: &'static str) -> Self {
		Self {
			status,
			code,
			reason: None,
			details: Vec::new(),
			retry_after: None,
		}
	}
	pub fn reason(mut self, reason: String) -> Self {
		self.reason = Some(reason);
		self
	}
	pub fn missing(mut self, details: Vec<serde_json::Value>) -> Self {
		self.details = details;
		self
	}
	pub fn retry_after(mut self, seconds: u16) -> Self {
		self.retry_after = Some(seconds);
		self
	}
	pub const fn unavailable() -> Self {
		Self::new(503, "Unavailable")
	}
	pub const fn invalid() -> Self {
		Self::new(400, "InvalidRequest")
	}
}
impl From<tokio_postgres::Error> for ApiError {
	fn from(_: tokio_postgres::Error) -> Self {
		Self::unavailable()
	}
}
impl From<crate::state::StateError> for ApiError {
	fn from(error: crate::state::StateError) -> Self {
		match error {
			crate::state::StateError::Peer("RECOVERY_RESOURCE_BUSY") => {
				Self::new(409, "ResourceBusy").reason("На площадке уже выполняется возвращение; дождитесь результата текущей операции".into())
			}
			crate::state::StateError::Peer("EVENT_SIZE_OR_RECORD" | "ACTION_GROUP_LIMIT" | "GROUP_BYTES_LIMIT") => Self::new(413, "RequestTooLarge"),
			_ => Self::unavailable(),
		}
	}
}
impl From<crate::security::CryptoError> for ApiError {
	fn from(_: crate::security::CryptoError) -> Self {
		Self::new(503, "MasterKeyUnavailable")
	}
}
impl IntoResponse for ApiError {
	fn into_response(self) -> Response {
		let id = super::audit::request_id().unwrap_or_else(uuid::Uuid::new_v4).to_string();
		let mut response = (
			StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
			Json(
				serde_json::json!({"code":self.code,"message":self.reason.as_deref().unwrap_or("Запрос не может быть выполнен"),"requestId":id,"details":self.details}),
			),
		)
			.into_response();
		response.headers_mut().insert("cache-control", "no-store".parse().unwrap());
		response.headers_mut().insert("x-request-id", id.parse().unwrap());
		if let Some(seconds) = self.retry_after.or((self.status == 429).then_some(60)) {
			response.headers_mut().insert("retry-after", seconds.to_string().parse().unwrap());
		}
		response
	}
}
