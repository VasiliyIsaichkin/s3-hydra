use super::{ObjectService, get::ReadPlan, model::unavailable, registry::Source};
use aws_sdk_s3::primitives::ByteStream;
use bytes::Bytes;
use s3s::{S3Result, dto::StreamingBlob};
use sha2::{Digest, Sha256};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::sync::OwnedSemaphorePermit;
use uuid::Uuid;

struct Candidate {
	source: Source,
	version: Option<String>,
	etag: Option<String>,
}
// The SDK's customizable operation future is Send, not Sync. Polling still has
// exclusive access; the mutex supplies Sync without unsafe or another task.
struct SyncPoll<S>(std::sync::Mutex<std::pin::Pin<Box<S>>>);
impl<S: futures_util::Stream> futures_util::Stream for SyncPoll<S> {
	type Item = S::Item;
	fn poll_next(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Self::Item>> {
		self.get_mut().0.get_mut().expect("exclusive stream access").as_mut().poll_next(cx)
	}
}
struct ReadState {
	service: Arc<ObjectService>,
	plan: ReadPlan,
	candidates: VecDeque<Candidate>,
	body: ByteStream,
	source: Uuid,
	ttfb: Duration,
	received: u64,
	pending: Option<Bytes>,
	hash: Sha256,
	done: bool,
	_credits: OwnedSemaphorePermit,
	_slot: OwnedSemaphorePermit,
}
pub async fn open(
	service: Arc<ObjectService>,
	plan: &ReadPlan,
	sources: Vec<Source>,
	rows: Vec<tokio_postgres::Row>,
	slot: OwnedSemaphorePermit,
	reserved: Option<OwnedSemaphorePermit>,
) -> S3Result<StreamingBlob> {
	let mut candidates = VecDeque::new();
	for source in sources {
		for row in rows.iter().filter(|r| r.get::<_, Uuid>(0) == source.id) {
			let version: Option<String> = row.get(1);
			let etag: Option<String> = row.get(2);
			if etag.is_none() && version.as_deref().is_none_or(|s| s == "null") {
				continue;
			}
			candidates.push_back(Candidate {
				source: source.clone(),
				version,
				etag,
			});
		}
	}
	let credits_needed = 2 * (plan.end - plan.start).clamp(1, 1048576) as u32;
	if service.memory_bytes < credits_needed as usize {
		return Err(s3s::s3_error!(SlowDown));
	}
	let credits = if let Some(credits) = reserved {
		credits
	} else {
		tokio::time::timeout(Duration::from_secs(5), service.memory.clone().acquire_many_owned(credits_needed))
			.await
			.map_err(|_| s3s::s3_error!(SlowDown))?
			.map_err(unavailable)?
	};
	let (body, source, ttfb) = next(&service, plan, &mut candidates, 0).await.map_err(unavailable)?;
	service.budget.observe();
	let state = ReadState {
		service,
		plan: plan.clone(),
		candidates,
		body,
		source,
		ttfb,
		received: 0,
		pending: None,
		hash: Sha256::new(),
		done: false,
		_credits: credits,
		_slot: slot,
	};
	// Empty payloads must be verified before returning response headers.
	if plan.end == plan.start {
		let mut state = state;
		if plan.sha.as_slice() != Sha256::digest([]).as_slice() {
			return Err(s3s::s3_error!(ServiceUnavailable));
		}
		while let Some(part) = tokio::time::timeout(Duration::from_secs(5), state.body.next()).await.map_err(unavailable)? {
			if !part.map_err(unavailable)?.is_empty() {
				return Err(s3s::s3_error!(ServiceUnavailable));
			}
		}
		return Ok(StreamingBlob::from_bytes(Bytes::new()));
	}
	Ok(StreamingBlob::wrap(SyncPoll(std::sync::Mutex::new(Box::pin(
		futures_util::stream::try_unfold(state, |mut state| async move {
			if state.done {
				return Ok::<_, std::io::Error>(None);
			}
			loop {
				let frame = tokio::time::timeout(Duration::from_secs(5), state.body.next()).await;
				match frame {
					Ok(Some(Ok(bytes))) => {
						// Keep the last non-empty frame until integrity is verified. An
						// empty transport frame must not release the final payload early.
						if bytes.is_empty() {
							continue;
						}
						if bytes.len() > 1048576 {
							return Err(std::io::Error::other("source_frame_budget"));
						}
						state.received += bytes.len() as u64;
						if state.received > state.plan.end - state.plan.start {
							return Err(std::io::Error::other("source_length_mismatch"));
						}
						state.hash.update(&bytes);
						if let Some(previous) = state.pending.replace(bytes) {
							return Ok(Some((previous, state)));
						}
					}
					Ok(None) if state.received == state.plan.end - state.plan.start => {
						if !state.plan.ranged && state.hash.clone().finalize().as_slice() != state.plan.sha {
							return Err(std::io::Error::other("source_integrity_failed"));
						}
						state.done = true;
						state.service.registry.success(state.source, state.ttfb);
						return Ok(state.pending.take().map(|bytes| (bytes, state)));
					}
					_ => {
						if state.received >= state.plan.end - state.plan.start {
							return Err(std::io::Error::other("source_uncertain_eof"));
						}
						let failed = state.source;
						state.candidates.retain(|c| c.source.id != failed);
						let (body, source, ttfb) = next(&state.service, &state.plan, &mut state.candidates, state.received).await?;
						state.body = body;
						state.source = source;
						state.ttfb = ttfb;
					}
				}
			}
		}),
	)))))
}

async fn next(
	service: &ObjectService,
	plan: &ReadPlan,
	candidates: &mut VecDeque<Candidate>,
	received: u64,
) -> Result<(ByteStream, Uuid, Duration), std::io::Error> {
	let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
	while let Some(candidate) = candidates.pop_front() {
		let source = candidate.source.id;
		let started = std::time::Instant::now();
		let attempt = fetch(service, plan, &candidate, received);
		let candidate_deadline = deadline.min(tokio::time::Instant::now() + Duration::from_secs(5));
		match tokio::time::timeout_at(candidate_deadline, attempt).await {
			Ok(Ok(body)) => return Ok((body, source, started.elapsed())),
			Err(_) if tokio::time::Instant::now() >= deadline => break,
			Ok(Err(Failure::Mapping)) => {}
			_ => candidates.retain(|c| c.source.id != source),
		}
	}
	Err(std::io::Error::other("source_resume_unavailable"))
}

enum Failure {
	Provider,
	Mapping,
}
impl From<s3s::S3Error> for Failure {
	fn from(_: s3s::S3Error) -> Self {
		Self::Provider
	}
}
async fn fetch(service: &ObjectService, plan: &ReadPlan, candidate: &Candidate, received: u64) -> Result<ByteStream, Failure> {
	let source = &candidate.source;
	let guard = &service.management.recovery;
	let current:bool=service.pools.foreground.get().await.map_err(unavailable)?.query_one("SELECT EXISTS(SELECT 1 FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id JOIN replica_state r ON r.source_id=s.id JOIN bucket_source b ON b.source_id=s.id WHERE r.revision_id=$1 AND s.id=$2 AND s.config_generation=$3 AND c.generation=$4 AND s.applied_config_generation=s.config_generation AND s.applied_credential_generation=c.generation AND NOT s.deleted AND NOT c.deleted AND r.state='verified' AND b.bucket_id=$5 AND b.desired_enabled AND b.applied_state='active') AND EXISTS(SELECT 1 FROM runtime_state WHERE installation_id=$6 AND site_id=$7 AND epoch=$8 AND NOT recovery_required AND writer_ready)", &[&plan.revision,&source.id,&source.config,&source.credential,&plan.bucket,&guard.installation,&guard.site,&guard.epoch]).await.map_err(unavailable)?.get(0);
	if !current {
		return Err(Failure::Provider);
	}
	let ranged = plan.ranged || received > 0;
	let start = plan.start + received;
	let range = ranged.then(|| format!("bytes={start}-{}", plan.end - 1));
	let observation = crate::sources::observation::Observation::default();
	let request = source
		.native
		.reader()
		.get_object()
		.bucket(&source.native.descriptor.bucket)
		.key(&plan.key)
		.set_version_id(candidate.version.clone())
		.set_if_match(candidate.etag.clone())
		.set_range(range);
	let result = source.native.read_get(request, &observation).await.map_err(|e| {
		if e.raw_response().is_some_and(|r| matches!(r.status().as_u16(), 404 | 412)) {
			Failure::Mapping
		} else {
			Failure::Provider
		}
	})?;
	if observation.status() != Some(if ranged { 206 } else { 200 })
		|| result.content_length() != Some((plan.end - start) as i64)
		|| result.e_tag() != candidate.etag.as_deref()
		|| (plan.verify_metadata && result.metadata().cloned().unwrap_or_default() != plan.properties.metadata)
		|| (ranged && result.content_range() != Some(format!("bytes {start}-{}/{}", plan.end - 1, plan.size).as_str()))
	{
		return Err(Failure::Provider);
	}
	Ok(result.body)
}
