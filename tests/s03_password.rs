use s3_hydra::password::Passwords;
use secrecy::{ExposeSecret, SecretString};
#[tokio::test]
async fn argon2_profile_salt_and_verification() {
	let passwords = Passwords;
	let hash = passwords.hash(SecretString::from("synthetic-password-canary")).await.unwrap();
	assert!(hash.expose_secret().starts_with("$argon2id$v=19$m=19456,t=2,p=1$"));
	assert!(passwords.verify(SecretString::from("synthetic-password-canary"), hash.clone()).await.unwrap());
	assert!(!passwords.verify(SecretString::from("incorrect-password"), hash.clone()).await.unwrap());
	assert_ne!(
		hash.expose_secret(),
		passwords.hash(SecretString::from("synthetic-password-canary")).await.unwrap().expose_secret()
	);
}
