#[path = "s02/storage.rs"]
mod a_storage;
#[path = "s02/concurrency.rs"]
mod concurrency;
#[path = "s02/crashes.rs"]
mod crashes;
#[path = "s02/failures.rs"]
mod failures;
#[path = "s02/guard_overlap.rs"]
mod guard_overlap;
#[path = "s02/recovery.rs"]
mod recovery;
#[path = "s02/support.rs"]
mod support;
use std::path::PathBuf;

#[tokio::test]
async fn migrate_cli_applies_and_repeats_over_verified_tls() {
	let config = PathBuf::from(std::env::var("HYDRA_STATE_TEST_CONFIG").expect("local TLS fixture required"));
	for _ in 0..2 {
		let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_s3-hydra"))
			.args(["migrate", "--config"])
			.arg(&config)
			.output()
			.await
			.unwrap();
		assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
	}
}
