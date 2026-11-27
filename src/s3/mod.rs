pub(crate) mod auth;
mod backend;
pub(crate) mod listing;
mod version_listing;

use crate::objects::ObjectService;
use std::sync::Arc;

pub fn service(state: Arc<ObjectService>) -> s3s::service::S3Service {
	let mut config = s3s::config::S3Config::default();
	config.expected_region = Some(state.frontend.region.parse().expect("validated region"));
	config.aws_chunked_stream_max_chunk_size = state.frontend.max_signed_chunk_bytes;
	config.xml_max_body_size = 262144;
	config.payload_length_extension = false;
	let mut builder = s3s::service::S3ServiceBuilder::new(backend::Backend(state.clone()));
	builder.set_config(Arc::new(s3s::config::StaticConfigProvider::new(Arc::new(config))));
	builder.set_host(s3s::host::MultiDomain::new(&state.frontend.virtual_host_domains).expect("validated domains"));
	builder.set_auth(auth::Auth(state.clone()));
	builder.set_access(auth::Access(state));
	builder.build()
}

pub async fn serve(listener: tokio::net::TcpListener, state: Arc<ObjectService>, mut shutdown: tokio::sync::watch::Receiver<bool>) -> std::io::Result<()> {
	use http_body_util::BodyExt;
	use hyper_util::{
		rt::{TokioExecutor, TokioIo, TokioTimer},
		server::conn::auto::Builder,
	};
	let budget = state.budget.clone();
	let lifecycle = state.management.lifecycle.clone();
	let connections = state.connections.clone();
	let limits = state.connection_limits.clone();
	let grace = state.shutdown_grace;
	let writer = state.management.is_writer();
	let reconstruction_guard = state.management.recovery.clone();
	let service = service(state);
	let mut tasks = tokio::task::JoinSet::new();
	loop {
		tokio::select! {
			_ = shutdown.changed() => break,
			Some(_) = tasks.join_next(), if !tasks.is_empty() => {},
			accepted = listener.accept() => {
				let (socket, _) = accepted.inspect_err(|error| {
					eprintln!("{}", serde_json::json!({"event":"s3_accept_failed","kind":format!("{:?}",error.kind()),"osCode":error.raw_os_error()}));
				})?;
				let Ok(permit)=connections.clone().try_acquire_owned() else {drop(socket);continue;};
				let service = service.clone();
				let budget = budget.clone();
				let reconstruction_guard = reconstruction_guard.clone();
				let life = lifecycle.clone();
				let began = Arc::new(tokio::sync::Notify::new());
				let first = began.clone();
				let service = hyper::service::service_fn(move |request:hyper::Request<hyper::body::Incoming>| {
					first.notify_one();
					let service = service.clone();
					let life = life.clone();
					let budget = budget.clone();
					let reconstruction_guard = reconstruction_guard.clone();
					async move {
						let Some(admission)=life.admit() else {
							return Ok(hyper::Response::builder().status(503)
								.header("content-type","application/xml").header("retry-after","1")
								.body(s3s::Body::http_body(http_body_util::Full::new(bytes::Bytes::from_static(b"<Error><Code>ServiceUnavailable</Code><Message>Instance is draining</Message></Error>")))).expect("constant response"));
						};
						let foreground=budget.foreground();
						if reconstruction_guard.permits_background() && !reconstruction_guard.permits_s3() {
							let reason:&'static[u8]=if reconstruction_guard.permits_native_background() {b"<Error><Code>ServiceUnavailable</Code><Message>PEER_JOIN_PENDING</Message></Error>"} else {b"<Error><Code>ServiceUnavailable</Code><Message>S3_RECONSTRUCTION_INERT</Message></Error>"};
							return Ok(hyper::Response::builder().status(503).header("content-type","application/xml").header("retry-after","1")
								.body(s3s::Body::http_body(http_body_util::Full::new(bytes::Bytes::from_static(reason)))).expect("constant response"));
						}
						// s3s may collect XML/upload bodies before S3Access::check.
						// P11 has one immutable writer site; reject every changing
						// method before calling that parser or issuing native intents.
						if !writer && !matches!(*request.method(),hyper::Method::GET|hyper::Method::HEAD) {
							let mut response=hyper::Response::builder().status(503).header("content-type","application/xml").header("retry-after","1");
							if matches!(request.version(),hyper::Version::HTTP_10|hyper::Version::HTTP_11){response=response.header("connection","close");}
							return Ok(response.body(s3s::Body::http_body(http_body_util::Full::new(bytes::Bytes::from_static(b"<Error><Code>ServiceUnavailable</Code><Message>STANDBY_READ_ONLY</Message></Error>")))).expect("constant response"));
						}
						hyper::service::Service::call(&service,request).await.map(|mut response| {
							if matches!(response.status().as_u16(),429|503) && !response.headers().contains_key("retry-after") {
								response.headers_mut().insert("retry-after",hyper::header::HeaderValue::from_static("1"));
							}
							response.map(|body|s3s::Body::http_body(body.map_frame(move|frame| {let _=(&foreground,&admission); frame})))
						})
					}
				});
				let mut stopping = shutdown.clone();
				let limits = limits.clone();
				let life = lifecycle.clone();
				tasks.spawn(async move {
					let _permit=permit;
					let mut builder = Builder::new(TokioExecutor::new());
					builder.http1().timer(TokioTimer::new()).header_read_timeout(limits.header_timeout);
					builder.http2().max_concurrent_streams(limits.max_h2_streams);
					let connection = builder.serve_connection(TokioIo::new(socket), service);
					tokio::pin!(connection);
					let mut draining=false;
					tokio::select! {
						_ = &mut connection => return,
						_ = stopping.changed() => {draining=true;},
						first=tokio::time::timeout(limits.header_timeout,began.notified())=>{if first.is_err(){return;}}
					}
					if !draining {
						tokio::select! {_=&mut connection=>return,_=stopping.changed()=>{}}
					}
					let deadline=life.begin_drain(grace);
					connection.as_mut().graceful_shutdown();
					let _=tokio::time::timeout_at(deadline,connection).await;
				});
			}
		}
	}
	drop(listener);
	while tasks.join_next().await.is_some() {}
	Ok(())
}
