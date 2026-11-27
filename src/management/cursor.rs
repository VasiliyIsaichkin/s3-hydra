use super::{ApiError, Management, Result, auth::Session};
use crate::security::{Envelope, SecretContext};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio_postgres::GenericClient;
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Scope {
	pub site: Uuid,
	pub generation: i64,
	session: Vec<u8>,
	auth_generation: i64,
	full: bool,
}

pub(super) async fn scope<C: GenericClient + Sync>(client: &C, state: &Management, session: &Session) -> Result<Scope> {
	let row = client
		.query_one(
			"SELECT active_generation FROM hydra.projection_state WHERE singleton AND active_generation=current_setting('hydra.projection_generation')::bigint",
			&[],
		)
		.await?;
	Ok(Scope {
		site: state.recovery.site,
		generation: row.get(0),
		session: session.token_hash.clone(),
		auth_generation: session.generation,
		full: session.full,
	})
}

fn context(state: &Management, purpose: &str) -> SecretContext {
	SecretContext {
		installation: state.installation,
		id: Uuid::nil(),
		owner: Uuid::nil(),
		purpose: format!("management_cursor_v1:{purpose}"),
	}
}

pub(super) fn seal<T: Serialize>(state: &Management, purpose: &str, value: &T) -> Result<String> {
	let data = SecretString::from(serde_json::to_string(value).map_err(|_| ApiError::unavailable())?);
	let envelope = state.keyring.encrypt(&context(state, purpose), &data)?;
	let mut packed = Vec::with_capacity(16 + 12 + envelope.ciphertext.len());
	packed.extend_from_slice(envelope.key_id.as_bytes());
	packed.extend_from_slice(&envelope.nonce);
	packed.extend_from_slice(&envelope.ciphertext);
	Ok(URL_SAFE_NO_PAD.encode(packed))
}

pub(super) fn open<T: DeserializeOwned>(state: &Management, purpose: &str, raw: &str) -> Result<T> {
	let invalid = ApiError::invalid;
	if raw.len() < 59 || raw.len() > 2048 {
		return Err(invalid());
	}
	let bytes = URL_SAFE_NO_PAD.decode(raw).map_err(|_| invalid())?;
	let envelope = Envelope {
		key_id: Uuid::from_slice(&bytes[..16]).map_err(|_| invalid())?,
		nonce: bytes[16..28].to_vec(),
		ciphertext: bytes[28..].to_vec(),
	};
	let text = state.keyring.decrypt(&context(state, purpose), &envelope).map_err(|_| invalid())?;
	serde_json::from_str(text.expose_secret()).map_err(|_| invalid())
}
