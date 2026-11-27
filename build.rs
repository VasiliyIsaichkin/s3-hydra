#![deny(unsafe_code)]

#[cfg(feature = "embedded-ui")]
mod build_ui;

fn main() -> Result<(), Box<dyn std::error::Error>> {
	#[cfg(feature = "embedded-ui")]
	build_ui::embed()?;
	println!("cargo:rerun-if-changed=docs/contracts/replication.proto");
	let mut config = prost_build::Config::new();
	config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
	// SourceCodeInfo is unnecessary at runtime and would feed protobuf comments
	// into the pinned build-only Markdown parser (RUSTSEC-2026-0433).
	config.skip_source_info();
	config.file_descriptor_set_path(std::path::PathBuf::from(std::env::var_os("OUT_DIR").ok_or("OUT_DIR missing")?).join("replication.descriptor.bin"));
	tonic_prost_build::configure()
		.codec_path("crate::replication::codec::BoundedCodec")
		.compile_with_config(config, &["docs/contracts/replication.proto"], &["docs/contracts"])?;
	Ok(())
}
