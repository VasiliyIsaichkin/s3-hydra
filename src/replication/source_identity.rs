use crate::state::{Result, StateError};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub struct State {
	pub config_generation: i64,
	pub credential_generation: i64,
	pub config_identity: Vec<u8>,
	pub credential_identity: Vec<u8>,
}

pub async fn state(tx: &Transaction<'_>, source: Uuid) -> Result<State> {
	let row=tx.query_opt("SELECT s.config_generation::bigint,c.generation::bigint,jsonb_build_array(s.endpoint,s.bucket_name,s.region,s.addressing_style,s.credential_id),k.id,k.access_key_id,e.key_id,e.nonce,e.ciphertext FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id JOIN key_material k ON k.id=c.key_material_id JOIN encrypted_secret e ON e.id=k.encrypted_secret_id WHERE s.id=$1",&[&source]).await?.ok_or(StateError::Peer("PENDING_SOURCE_CONFIGURATION"))?;
	let descriptor: Value = row.get(2);
	let mut credential = Sha256::new();
	credential.update(b"s3-hydra-credential-identity-v2\0");
	for value in [
		row.get::<_, Uuid>(3).as_bytes().to_vec(),
		row.get::<_, String>(4).into_bytes(),
		row.get::<_, Uuid>(5).as_bytes().to_vec(),
		row.get::<_, Vec<u8>>(6),
		row.get::<_, Vec<u8>>(7),
	] {
		credential.update((value.len() as u64).to_be_bytes());
		credential.update(value);
	}
	Ok(State {
		config_generation: row.get(0),
		credential_generation: row.get(1),
		config_identity: Sha256::digest(serde_json::to_vec(&descriptor).map_err(|_| StateError::Configuration)?).to_vec(),
		credential_identity: credential.finalize().to_vec(),
	})
}

pub async fn generations(
	tx: &Transaction<'_>,
	source: Uuid,
	config: u64,
	credential: u64,
	config_identity: &[u8],
	credential_identity: &[u8],
) -> Result<Option<(i64, i64)>> {
	if config_identity.is_empty() && credential_identity.is_empty() {
		return Ok(Some((
			i64::try_from(config).map_err(|_| StateError::Peer("PROJECTION_COUNTER"))?,
			i64::try_from(credential).map_err(|_| StateError::Peer("PROJECTION_COUNTER"))?,
		)));
	}
	if config_identity.len() != 32 || credential_identity.len() != 32 {
		return Err(StateError::Peer("SOURCE_IDENTITY_BOUNDS"));
	}
	let current = state(tx, source).await?;
	Ok(
		(current.config_identity == config_identity && current.credential_identity == credential_identity)
			.then_some((current.config_generation, current.credential_generation)),
	)
}

pub fn members(evidence: Vec<(String, u64)>, source: Uuid, foreign: (u64, u64), local: (i64, i64)) -> Value {
	let prefix = format!("{source}:{}:{}:", foreign.0, foreign.1);
	let local_prefix = format!("{source}:{}:{}:", local.0, local.1);
	Value::Object(
		evidence
			.into_iter()
			.map(|(identity, revision)| {
				(
					identity
						.strip_prefix(&prefix)
						.map_or_else(|| identity.clone(), |tail| format!("{local_prefix}{tail}")),
					json!(revision.to_string()),
				)
			})
			.collect(),
	)
}
