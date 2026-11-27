use aes_gcm::{
	Aes256Gcm, KeyInit, Nonce,
	aead::{Aead, Payload},
};
use base64::{
	Engine,
	engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use hmac::{Hmac, Mac};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use uuid::Uuid;
use zeroize::Zeroizing;

#[derive(Debug, thiserror::Error)]
#[error("master_key_unavailable: защищённый материал недоступен")]
pub struct CryptoError;
#[derive(Clone)]
pub struct SecretContext {
	pub installation: Uuid,
	pub id: Uuid,
	pub owner: Uuid,
	pub purpose: String,
}
#[derive(Clone)]
pub struct Envelope {
	pub key_id: Uuid,
	pub nonce: Vec<u8>,
	pub ciphertext: Vec<u8>,
}
pub struct KeyRing {
	pub active: Uuid,
	keys: BTreeMap<Uuid, Zeroizing<Vec<u8>>>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Injected {
	version: u32,
	active_key_id: Uuid,
	keys: BTreeMap<Uuid, String>,
}
impl SecretContext {
	fn aad(&self) -> Vec<u8> {
		serde_json::to_vec(&("credential_aead_v1", self.installation, self.id, &self.purpose, self.owner, 1)).expect("fixed serializable tuple")
	}
}
impl KeyRing {
	pub fn contains_key(&self, id: Uuid) -> bool {
		self.keys.contains_key(&id)
	}
	pub fn parse(value: &SecretString) -> Result<Self, CryptoError> {
		let input: Injected = serde_json::from_str(value.expose_secret()).map_err(|_| CryptoError)?;
		if input.version != 1 || input.keys.is_empty() || input.keys.len() > 32 || input.active_key_id.is_nil() {
			return Err(CryptoError);
		}
		let mut keys = BTreeMap::new();
		for (id, value) in input.keys {
			let encoded = Zeroizing::new(value);
			let decoded = Zeroizing::new(STANDARD.decode(encoded.as_bytes()).map_err(|_| CryptoError)?);
			if id.is_nil() || decoded.len() != 32 {
				return Err(CryptoError);
			}
			keys.insert(id, decoded);
		}
		if !keys.contains_key(&input.active_key_id) {
			return Err(CryptoError);
		}
		Ok(Self {
			active: input.active_key_id,
			keys,
		})
	}
	pub fn encrypt(&self, context: &SecretContext, secret: &SecretString) -> Result<Envelope, CryptoError> {
		let mut nonce = [0; 12];
		getrandom::fill(&mut nonce).map_err(|_| CryptoError)?;
		let cipher = Aes256Gcm::new_from_slice(self.keys.get(&self.active).ok_or(CryptoError)?).map_err(|_| CryptoError)?;
		let ciphertext = cipher
			.encrypt(
				&Nonce::from(nonce),
				Payload {
					msg: secret.expose_secret().as_bytes(),
					aad: &context.aad(),
				},
			)
			.map_err(|_| CryptoError)?;
		Ok(Envelope {
			key_id: self.active,
			nonce: nonce.to_vec(),
			ciphertext,
		})
	}
	pub fn decrypt(&self, context: &SecretContext, envelope: &Envelope) -> Result<SecretString, CryptoError> {
		let nonce: [u8; 12] = envelope.nonce.as_slice().try_into().map_err(|_| CryptoError)?;
		let cipher = Aes256Gcm::new_from_slice(self.keys.get(&envelope.key_id).ok_or(CryptoError)?).map_err(|_| CryptoError)?;
		let plain = Zeroizing::new(
			cipher
				.decrypt(
					&Nonce::from(nonce),
					Payload {
						msg: &envelope.ciphertext,
						aad: &context.aad(),
					},
				)
				.map_err(|_| CryptoError)?,
		);
		Ok(SecretString::from(std::str::from_utf8(&plain).map_err(|_| CryptoError)?))
	}
	pub fn request_digest(&self, key: Uuid, data: &[u8]) -> Result<Vec<u8>, CryptoError> {
		let key = self.keys.get(&key).ok_or(CryptoError)?;
		let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| CryptoError)?;
		mac.update(b"hydra-management-idempotency-v1\0");
		mac.update(data);
		Ok(mac.finalize().into_bytes().to_vec())
	}
	fn cursor_mac(&self, key: Uuid, data: &[u8]) -> Result<Hmac<Sha256>, CryptoError> {
		let key = self.keys.get(&key).ok_or(CryptoError)?;
		let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| CryptoError)?;
		mac.update(b"hydra-s3-list-cursor-v1\0");
		mac.update(data);
		Ok(mac)
	}
	pub fn sign_cursor(&self, key: Uuid, data: &[u8]) -> Result<Vec<u8>, CryptoError> {
		Ok(self.cursor_mac(key, data)?.finalize().into_bytes().to_vec())
	}
	pub fn verify_cursor(&self, key: Uuid, data: &[u8], signature: &[u8]) -> Result<(), CryptoError> {
		self.cursor_mac(key, data)?.verify_slice(signature).map_err(|_| CryptoError)
	}
}
pub fn random_token() -> Result<SecretString, CryptoError> {
	let mut bytes = Zeroizing::new([0; 32]);
	getrandom::fill(bytes.as_mut()).map_err(|_| CryptoError)?;
	Ok(SecretString::from(URL_SAFE_NO_PAD.encode(bytes.as_ref())))
}
pub fn hash(value: &[u8]) -> Vec<u8> {
	Sha256::digest(value).to_vec()
}
pub fn csrf(token: &SecretString) -> SecretString {
	let mut mac = Hmac::<Sha256>::new_from_slice(token.expose_secret().as_bytes()).expect("HMAC accepts arbitrary key length");
	mac.update(b"hydra-session-csrf-v1");
	SecretString::from(URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes()))
}
