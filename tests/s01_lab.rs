#![deny(unsafe_code)]

#[test]
fn lab_runner_contracts_and_fault_controls_pass() {
	let output = std::process::Command::new("bun")
		.args(["test", "tools/lab", "--timeout", "30000"])
		.current_dir(env!("CARGO_MANIFEST_DIR"))
		.env("HYDRA_LAB_TEST_BINARY", env!("CARGO_BIN_EXE_s3-hydra"))
		.output()
		.expect("Bun lab tests must execute");
	assert!(
		output.status.success(),
		"lab contracts failed: {}{}",
		String::from_utf8_lossy(&output.stdout),
		String::from_utf8_lossy(&output.stderr)
	);
}
