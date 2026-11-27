use axum::{
	body::Body,
	extract::Request,
	http::{HeaderMap, Method, header},
	response::Response,
};
use uuid::Uuid;

const HTML: &[u8] = include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"), "/ui/dist/index.html"));
const CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; font-src 'self'; img-src 'self' data:; \
                  connect-src 'self'; base-uri 'none'; object-src 'none'; frame-ancestors 'none'; form-action 'self'";
include!(concat!(env!("OUT_DIR"), "/ui_assets.rs"));

pub(super) fn reply(request: &Request) -> Option<Response> {
	let head = request.method() == Method::HEAD;
	if !head && request.method() != Method::GET {
		return None;
	}
	let path = request.uri().path();
	if let Ok(index) = ASSETS.binary_search_by_key(&path, |(name, _, _)| *name) {
		let (_, mime, bytes) = ASSETS[index];
		return Some(content(bytes, mime, "public, max-age=31536000, immutable", head));
	}
	if !known_path(path) || !accepts_html(request.headers()) {
		return None;
	}
	let mut html = content(HTML, "text/html; charset=utf-8", "no-cache", head);
	let headers = html.headers_mut();
	headers.insert(header::CONTENT_SECURITY_POLICY, header::HeaderValue::from_static(CSP));
	headers.insert(header::VARY, header::HeaderValue::from_static("Accept"));
	headers.insert(header::REFERRER_POLICY, header::HeaderValue::from_static("no-referrer"));
	Some(html)
}

fn content(bytes: &'static [u8], mime: &'static str, cache: &'static str, head: bool) -> Response {
	axum::http::Response::builder()
		.header(header::CONTENT_TYPE, mime)
		.header(header::CONTENT_LENGTH, bytes.len())
		.header(header::CACHE_CONTROL, cache)
		.header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
		.body(if head { Body::empty() } else { Body::from(bytes) })
		.expect("static response headers")
}

fn accepts_html(headers: &HeaderMap) -> bool {
	headers.get_all(header::ACCEPT).iter().filter_map(|value| value.to_str().ok()).any(|value| {
		value.split(',').any(|item| {
			let mut parts = item.split(';');
			parts.next().is_some_and(|media| media.trim().eq_ignore_ascii_case("text/html"))
				&& parts
					.filter_map(|part| part.split_once('='))
					.find(|(name, _)| name.trim().eq_ignore_ascii_case("q"))
					.is_none_or(|(_, quality)| quality.trim().parse::<f32>().is_ok_and(|q| q > 0.0 && q <= 1.0))
		})
	})
}

fn known_path(path: &str) -> bool {
	let Some(path) = path.strip_prefix('/') else { return false };
	let mut parts = path.splitn(4, '/');
	match (parts.next(), parts.next(), parts.next(), parts.next()) {
		(Some("" | "login" | "buckets" | "sources" | "sites" | "operations" | "recovery" | "access" | "settings"), None, None, None)
		| (Some("access"), Some("users" | "principals" | "keys" | "credentials" | "audit"), None, None) => true,
		(Some("buckets" | "sources" | "sites" | "operations"), Some(id), None, None)
		| (Some("recovery"), Some("snapshots" | "s3" | "uploads"), Some(id), None) => id.len() == 36 && Uuid::parse_str(id).is_ok(),
		_ => false,
	}
}

#[cfg(test)]
#[path = "s15_assets.rs"]
mod s15_assets;
