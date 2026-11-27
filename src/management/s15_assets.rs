use axum::{body::Body, extract::Request, http::header};

fn request(method: &str, path: &str, accept: &str) -> Request {
	Request::builder()
		.method(method)
		.uri(path)
		.header(header::ACCEPT, accept)
		.body(Body::empty())
		.unwrap()
}

#[tokio::test]
async fn serves_html_only_for_known_navigation() {
	let id = "72aa0ab4-a84a-486a-9157-bdfa60893682";
	for path in [
		"/".into(),
		"/login".into(),
		"/settings".into(),
		"/recovery".into(),
		"/access".into(),
		format!("/buckets/{id}"),
		format!("/sources/{id}?tab=backpressure"),
		format!("/sites/{id}"),
		format!("/operations/{id}"),
		format!("/recovery/snapshots/{id}"),
		format!("/recovery/s3/{id}"),
		format!("/recovery/uploads/{id}"),
		"/access/users".into(),
		"/access/principals".into(),
		"/access/keys".into(),
		"/access/credentials".into(),
		"/access/audit".into(),
	] {
		let response = super::reply(&request("GET", &path, "text/html, application/xhtml+xml, */*;q=0.8")).unwrap();
		assert_eq!(response.status(), 200, "{path}");
		let headers = response.headers();
		assert_eq!(headers[header::CONTENT_TYPE], "text/html; charset=utf-8");
		assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
		assert_eq!(headers[header::VARY], "Accept");
		assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
		let csp = headers[header::CONTENT_SECURITY_POLICY].to_str().unwrap();
		assert!(csp.contains("script-src 'self';"));
		assert!(csp.contains("connect-src 'self';"));
		assert!(csp.contains("frame-ancestors 'none'"));
		let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
		assert!(std::str::from_utf8(&bytes).unwrap().contains("<title>s3-hydra</title>"));
	}
	for (method, path, accept) in [
		("POST", "/login", "text/html"),
		("GET", "/sources", "application/json"),
		("GET", "/sources", "text/html; q=0, */*"),
		("GET", "/api/v1/overview/attention", "text/html"),
		("GET", "/api/v1/not-present", "text/html"),
		("GET", "/assets/not-present.js", "text/html"),
		("GET", "/sources/missing.css", "text/html"),
		("GET", "/sources/%2ffoo", "text/html"),
		("GET", "/.vite/manifest.json", "text/html"),
		("GET", "/unregistered", "text/html"),
		("GET", "/access/other", "text/html"),
	] {
		assert!(super::reply(&request(method, path, accept)).is_none(), "{method} {path}");
	}
	let head = super::reply(&request("HEAD", "/settings", "text/html")).unwrap();
	assert_eq!(head.status(), 200);
	assert_ne!(head.headers()[header::CONTENT_LENGTH], "0");
	assert!(axum::body::to_bytes(head.into_body(), 1024).await.unwrap().is_empty());
}

#[tokio::test]
async fn serves_only_manifest_assets_with_their_mime_and_immutable_cache() {
	let html = super::reply(&request("GET", "/", "text/html")).unwrap();
	let html = axum::body::to_bytes(html.into_body(), 1024 * 1024).await.unwrap();
	let html = std::str::from_utf8(&html).unwrap();
	let mut theme = false;
	let mut stylesheet = false;
	for &(path, _, expected_body) in super::ASSETS {
		let response = super::reply(&request("GET", path, "*/*")).unwrap();
		assert_eq!(response.headers()[header::CACHE_CONTROL], "public, max-age=31536000, immutable");
		assert_eq!(response.headers()[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
		let mime = response.headers()[header::CONTENT_TYPE].to_str().unwrap();
		if path.ends_with(".js") {
			assert_eq!(mime, "text/javascript; charset=utf-8");
		} else if path.ends_with(".css") {
			assert_eq!(mime, "text/css; charset=utf-8");
			stylesheet = true;
		} else if path.ends_with(".woff2") {
			assert_eq!(mime, "font/woff2");
		}
		if path.starts_with("/assets/theme-") {
			assert!(html.contains(&format!("<script src=\"{path}\"")));
			theme = true;
		}
		assert_eq!(
			axum::body::to_bytes(response.into_body(), 16 * 1024 * 1024).await.unwrap().as_ref(),
			expected_body
		);
	}
	assert!(theme && stylesheet);
}
