use serde_json::{Map, Value};
use std::{collections::BTreeMap, fs, io, path::Path};

const DIST: &str = "ui/dist";
const MANIFEST: &str = "ui/dist/.vite/manifest.json";
const MAX_MANIFEST_BYTES: u64 = 512 * 1024;
const MAX_ASSETS: usize = 512;

pub fn embed() -> io::Result<()> {
	println!("cargo:rerun-if-changed={DIST}");
	let contents = read_manifest()?;
	let manifest = contents.as_object().ok_or_else(|| invalid("expected an object"))?;
	let assets = collect(manifest)?;
	regular_file(Path::new(DIST).join("index.html").as_path())?;
	let mut generated = String::from("static ASSETS: &[(&str, &str, &[u8])] = &[\n");
	for (asset, mime) in assets {
		regular_file(Path::new(DIST).join(asset).as_path())?;
		generated.push_str(&format!(
			"\t(\"/{asset}\", {mime:?}, include_bytes!(concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/{DIST}/{asset}\"))),\n"
		));
	}
	generated.push_str("];\n");
	let out = std::env::var_os("OUT_DIR").ok_or_else(|| io::Error::other("OUT_DIR missing"))?;
	fs::write(Path::new(&out).join("ui_assets.rs"), generated)
}

fn invalid(reason: &str) -> io::Error {
	io::Error::new(
		io::ErrorKind::InvalidData,
		format!("Invalid embedded UI manifest: {reason}. Run `bun run build:ui`."),
	)
}

fn regular_file(path: &Path) -> io::Result<fs::Metadata> {
	let metadata = fs::symlink_metadata(path).map_err(|_| invalid(&format!("missing {}", path.display())))?;
	if !metadata.is_file() {
		return Err(invalid(&format!("{} must be a regular file", path.display())));
	}
	Ok(metadata)
}

fn read_manifest() -> io::Result<Value> {
	for directory in [DIST, "ui/dist/assets", "ui/dist/.vite"] {
		if !fs::symlink_metadata(directory).is_ok_and(|metadata| metadata.is_dir()) {
			return Err(invalid(&format!("{directory} must be a directory")));
		}
	}
	if regular_file(Path::new(MANIFEST))?.len() > MAX_MANIFEST_BYTES {
		return Err(invalid("manifest too large"));
	}
	serde_json::from_slice(&fs::read(MANIFEST)?).map_err(|_| invalid("invalid JSON"))
}

fn collect(manifest: &Map<String, Value>) -> io::Result<BTreeMap<&str, &'static str>> {
	let entry = manifest.get("index.html").ok_or_else(|| invalid("index.html entry missing"))?;
	if entry.get("isEntry").and_then(Value::as_bool) != Some(true)
		|| !entry.get("file").and_then(Value::as_str).is_some_and(|name| name.ends_with(".js"))
		|| manifest.len() > MAX_ASSETS
	{
		return Err(invalid("invalid application entry or too many records"));
	}
	let mut assets = BTreeMap::new();
	for record in manifest.values() {
		let file = record.get("file").and_then(Value::as_str).ok_or_else(|| invalid("record has no file"))?;
		assets.insert(file, asset_mime(file)?);
		for field in ["css", "assets", "imports", "dynamicImports"] {
			let Some(entries) = record.get(field) else { continue };
			for item in entries.as_array().ok_or_else(|| invalid("invalid manifest list"))? {
				let name = item.as_str().ok_or_else(|| invalid("invalid manifest reference"))?;
				if matches!(field, "imports" | "dynamicImports") {
					if !manifest.contains_key(name) {
						return Err(invalid("unresolved chunk reference"));
					}
				} else {
					assets.insert(name, asset_mime(name)?);
				}
			}
		}
	}
	if assets.len() > MAX_ASSETS || !assets.keys().any(|name| name.starts_with("assets/theme-") && name.ends_with(".js")) {
		return Err(invalid("first-paint theme missing or too many files"));
	}
	Ok(assets)
}

fn asset_mime(path: &str) -> io::Result<&'static str> {
	let file = path.strip_prefix("assets/").ok_or_else(|| invalid("file outside assets/"))?;
	if file.len() > 200 || !file.bytes().all(|value| value.is_ascii_alphanumeric() || matches!(value, b'-' | b'_' | b'.')) {
		return Err(invalid("invalid asset filename"));
	}
	let (stem, ext) = file.rsplit_once('.').ok_or_else(|| invalid("asset extension missing"))?;
	// Rolldown uses eight base64url characters. The classic theme script uses
	// sixteen hex characters, so a '-' inside a generated hash is legal.
	let hashed = [8, 16].iter().any(|size| {
		stem.len()
			.checked_sub(size + 1)
			.is_some_and(|separator| separator > 0 && stem.as_bytes()[separator] == b'-')
	});
	if !hashed {
		return Err(invalid("invalid asset hash"));
	}
	match ext {
		"js" | "mjs" => Ok("text/javascript; charset=utf-8"),
		"css" => Ok("text/css; charset=utf-8"),
		"woff2" => Ok("font/woff2"),
		"woff" => Ok("font/woff"),
		"svg" => Ok("image/svg+xml"),
		"png" => Ok("image/png"),
		"jpg" | "jpeg" => Ok("image/jpeg"),
		"webp" => Ok("image/webp"),
		_ => Err(invalid("unsupported asset MIME")),
	}
}
