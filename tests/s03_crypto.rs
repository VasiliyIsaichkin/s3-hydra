use s3_hydra::security::{KeyRing, SecretContext};
use secrecy::{ExposeSecret, SecretString};
use uuid::Uuid;

#[test]
fn authenticated_encryption_binds_context_and_rotates_without_reset() {
	let first = Uuid::new_v4();
	let second = Uuid::new_v4();
	let ring = |active, old: bool| {
		KeyRing::parse(&SecretString::from(format!(
			r#"{{"version":1,"activeKeyId":"{active}","keys":{{"{second}":"AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI="{}}}}}"#,
			if old {
				format!(r#", "{first}":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=""#)
			} else {
				String::new()
			}
		)))
		.unwrap()
	};
	let context = SecretContext {
		installation: Uuid::new_v4(),
		id: Uuid::new_v4(),
		owner: Uuid::new_v4(),
		purpose: "own_key".into(),
	};
	let original = ring(first, true);
	let secret = SecretString::from("synthetic-crypto-canary");
	let encrypted = original.encrypt(&context, &secret).unwrap();
	let another = original.encrypt(&context, &secret).unwrap();
	assert_ne!(encrypted.nonce, another.nonce);
	assert!(!encrypted.ciphertext.windows(6).any(|w| w == b"canary"));
	let rotated = ring(second, true);
	assert_eq!(rotated.decrypt(&context, &encrypted).unwrap().expose_secret(), secret.expose_secret());
	assert!(ring(second, false).decrypt(&context, &encrypted).is_err());
	let mut tampered = encrypted.clone();
	tampered.ciphertext[0] ^= 1;
	assert!(rotated.decrypt(&context, &tampered).is_err());
	let mut wrong = context.clone();
	wrong.owner = Uuid::new_v4();
	assert!(rotated.decrypt(&wrong, &encrypted).is_err());
	let rewrapped = rotated.encrypt(&context, &rotated.decrypt(&context, &encrypted).unwrap()).unwrap();
	assert_eq!(rewrapped.key_id, second);
	assert_eq!(
		ring(second, false).decrypt(&context, &rewrapped).unwrap().expose_secret(),
		secret.expose_secret()
	);
}
