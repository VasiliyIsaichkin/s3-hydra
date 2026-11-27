use super::{
	ObjectService,
	conditions::TargetConditions,
	fanout::{FanoutWrite, Lifetime},
	model::*,
	registry::Source,
	settlement, staging, state,
};
use crate::state::types::Lease;
use aws_sdk_s3::{
	error::ProvideErrorMetadata,
	primitives::ByteStream,
	types::{CompletedMultipartUpload, CompletedPart},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use http_body_util::StreamBody;
use md5::Md5;
use sha2::{Digest, Sha256};
use std::{future::Future, sync::Arc};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use uuid::Uuid;

const PART: u64 = 8 * 1024 * 1024;
pub fn budget(sources: usize, queue: usize, chunk: usize) -> Option<usize> {
	sources.checked_mul(queue.checked_add(2)?)?.checked_add(2)?.checked_mul(chunk)
}
struct Chunk {
	bytes: Bytes,
	_permit: OwnedSemaphorePermit,
	_lifetime: Arc<Lifetime>,
}
impl AsRef<[u8]> for Chunk {
	fn as_ref(&self) -> &[u8] {
		&self.bytes
	}
}
struct Branch {
	attempt: Uuid,
	conditions: TargetConditions,
	sender: mpsc::Sender<Bytes>,
	finish: oneshot::Sender<staging::Completion>,
	grace: std::time::Duration,
}
struct Worker {
	source: Source,
	attempt: Uuid,
	lease: Lease,
	length: u64,
	properties: Properties,
	reader: Arc<Reader>,
	finish: oneshot::Receiver<staging::Completion>,
	ready: Option<oneshot::Sender<()>>,
}
struct Reader {
	data: Mutex<ReadState>,
	cancel: watch::Sender<bool>,
}
struct ReadState {
	receiver: mpsc::Receiver<Bytes>,
	pending: Bytes,
}

pub async fn large(service: Arc<ObjectService>, mut write: FanoutWrite) -> s3s::S3Result<MutationReceipt> {
	let length = write
		.input
		.content_length
		.and_then(|v| u64::try_from(v).ok())
		.ok_or_else(|| s3s::s3_error!(MissingContentLength))?;
	if length.div_ceil(PART) > 10000 {
		let _ = state::failed(&service, &write.lease).await;
		return Err(s3s::s3_error!(EntityTooLarge));
	}
	let lifetime = Arc::new(Lifetime {
		_credits: write.credits,
		_slot: write.slot,
	});
	let slots = Arc::new(Semaphore::new(write.sources.len() * (service.queue_chunks + 2) + 1));
	let (outcome, mut results) = mpsc::channel(write.sources.len());
	let mut branches = Vec::new();
	let mut readiness = futures_util::stream::FuturesUnordered::new();
	for (index, source) in write.sources.into_iter().enumerate() {
		let attempt = if index == 0 {
			write.first_attempt
		} else {
			state::attempt(&service, &write.lease, &source).await?
		};
		let conditions = if index == 0 {
			write.first_conditions.clone()
		} else {
			match super::conditions::put(&service, &write.lease, &source, &write.input).await {
				Ok(value) => value,
				Err(_) => {
					state::phase(&service, attempt, "rejected", None).await?;
					continue;
				}
			}
		};
		state::phase(&service, attempt, "create_dispatched", None).await?;
		let (sender, receiver) = mpsc::channel(service.queue_chunks);
		let (finish, done) = oneshot::channel();
		let (ready, opened) = oneshot::channel();
		readiness.push(opened);
		let (cancel, _) = watch::channel(false);
		let reader = Arc::new(Reader {
			data: Mutex::new(ReadState {
				receiver,
				pending: Bytes::new(),
			}),
			cancel,
		});
		let worker = Worker {
			source,
			attempt,
			lease: write.lease.clone(),
			length,
			properties: write.properties.clone(),
			reader,
			finish: done,
			ready: Some(ready),
		};
		let owned = service.clone();
		let result = outcome.clone();
		let guard = lifetime.clone();
		service
			.spawn_native(async move {
				let _guard = guard;
				let completion = run(owned, worker).await;
				let _ = result.send(completion).await;
			})
			.await;
		branches.push(Branch {
			attempt,
			conditions,
			sender,
			finish,
			grace: std::time::Duration::from_millis(100),
		});
	}
	drop(outcome);
	let mut body = write.input.body.take().ok_or_else(|| s3s::s3_error!(IncompleteBody))?;
	let mut md5 = Md5::new();
	let mut sha = Sha256::new();
	let mut count = 0u64;
	let mut buffer = BytesMut::with_capacity(service.chunk_bytes);
	let mut permit = Some(chunk_permit(slots.clone()).await?);
	let transfer: s3s::S3Result<()> = async {
		// Queue grace applies to a slow consumer, not connection/MPU setup.
		// Wait for one usable destination before consuming the client body.
		tokio::time::timeout(std::time::Duration::from_secs(5), async {
			while let Some(result) = readiness.next().await {
				if result.is_ok() {
					return Ok(());
				}
			}
			Err(s3s::s3_error!(ServiceUnavailable))
		})
		.await
		.map_err(|_| s3s::s3_error!(ServiceUnavailable))??;
		while let Some(chunk) = tokio::time::timeout(std::time::Duration::from_secs(5), body.next())
			.await
			.map_err(|_| s3s::s3_error!(RequestTimeout))?
		{
			let chunk = chunk.map_err(|_| s3s::s3_error!(BadDigest))?;
			count = count.checked_add(chunk.len() as u64).ok_or_else(|| s3s::s3_error!(EntityTooLarge))?;
			if count > length {
				return Err(s3s::s3_error!(IncompleteBody));
			}
			md5.update(&chunk);
			sha.update(&chunk);
			write.integrity.update(&chunk);
			let mut bytes = chunk.as_ref();
			while !bytes.is_empty() {
				let take = bytes.len().min(service.chunk_bytes - buffer.len());
				buffer.extend_from_slice(&bytes[..take]);
				bytes = &bytes[take..];
				if buffer.len() == service.chunk_bytes {
					// One copy coalesces transport frames and breaks references to
					// a potentially 8 MiB signed frame. Destinations share it.
					let data = Bytes::from_owner(Chunk {
						bytes: buffer.split().freeze(),
						_permit: permit.take().expect("producer credit"),
						_lifetime: lifetime.clone(),
					});
					distribute(&mut branches, data).await?;
					permit = Some(chunk_permit(slots.clone()).await?);
				}
			}
		}
		if count != length {
			return Err(s3s::s3_error!(IncompleteBody));
		}
		if !buffer.is_empty() {
			let data = Bytes::from_owner(Chunk {
				bytes: buffer.split().freeze(),
				_permit: permit.take().expect("producer credit"),
				_lifetime: lifetime.clone(),
			});
			distribute(&mut branches, data).await?;
		}
		Ok(())
	}
	.await;
	if let Err(error) = transfer {
		drop(branches);
		let _ = state::failed(&service, &write.lease).await;
		return Err(error);
	}
	let md5 = md5.finalize();
	let sha = sha.finalize().to_vec();
	if write.input.content_md5.as_ref().is_some_and(|expected| STANDARD.encode(md5) != *expected) {
		drop(branches);
		let _ = state::failed(&service, &write.lease).await;
		return Err(s3s::s3_error!(BadDigest));
	}
	if let Err(error) = write.integrity.verify(&md5, &sha, write.trailing) {
		drop(branches);
		let _ = state::failed(&service, &write.lease).await;
		return Err(error);
	}
	let mut facts = PayloadFacts {
		size: count as i64,
		sha256: sha,
		etag: format!("\"{}\"", md5.iter().map(|b| format!("{b:02x}")).collect::<String>()),
		properties: write.properties,
	};
	super::fanout::retain_logical_etag(&service, &mut facts, write.target_revision).await?;
	let facts = Arc::new(facts);
	let attempts: Vec<_> = branches
		.iter()
		.filter(|b| !b.sender.is_closed())
		.map(|b| (b.attempt, b.conditions.clone()))
		.collect();
	let allowed = match staging::authorize(&service, &write.lease, &facts, &attempts, &write.input, write.staged).await {
		Ok(allowed) => allowed,
		Err(error) => {
			let _ = state::failed(&service, &write.lease).await;
			return Err(error);
		}
	};
	write.lease = allowed.lease;
	let _final_renewal = state::renew(service.clone(), write.lease.clone());
	for branch in branches {
		if let Some(conditions) = allowed.conditions.get(&branch.attempt) {
			let _ = branch.finish.send(staging::Completion {
				lease: write.lease.clone(),
				conditions: conditions.clone(),
				facts: facts.clone(),
			});
		}
	}
	while let Some(result) = results.recv().await {
		if let Ok(copy) = result {
			let receipt = super::fanout::finish(&service, &write.lease, &facts, &copy, write.target_revision).await?;
			settlement::ready(&service, write.lease.operation).await?;
			return Ok(receipt);
		}
	}
	let _ = crate::state::operations::mark_indeterminate(&service.pools.foreground, &write.lease).await;
	Err(s3s::s3_error!(ServiceUnavailable))
}

async fn chunk_permit(slots: Arc<Semaphore>) -> s3s::S3Result<OwnedSemaphorePermit> {
	tokio::time::timeout(std::time::Duration::from_secs(5), slots.acquire_owned())
		.await
		.map_err(|_| s3s::s3_error!(SlowDown))?
		.map_err(unavailable)
}

async fn distribute(branches: &mut Vec<Branch>, data: Bytes) -> s3s::S3Result<()> {
	let mut retained = Vec::new();
	let mut blocked = Vec::new();
	for branch in branches.drain(..) {
		match branch.sender.try_send(data.clone()) {
			Ok(()) => retained.push(branch),
			Err(mpsc::error::TrySendError::Full(_)) => blocked.push(branch),
			Err(mpsc::error::TrySendError::Closed(_)) => {}
		}
	}
	if retained.is_empty() {
		// With no faster copy, normal bounded backpressure must preserve one
		// viable branch. Race the consumers, rather than choosing a slow leader.
		let mut waiting = futures_util::stream::FuturesUnordered::new();
		for branch in &blocked {
			let sender = branch.sender.clone();
			let attempt = branch.attempt;
			waiting.push(async move { sender.reserve_owned().await.map(|permit| (attempt, permit)) });
		}
		let (attempt, permit) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
			while let Some(result) = waiting.next().await {
				if let Ok(value) = result {
					return Ok(value);
				}
			}
			Err(s3s::s3_error!(ServiceUnavailable))
		})
		.await
		.map_err(|_| s3s::s3_error!(ServiceUnavailable))??;
		permit.send(data.clone());
		let index = blocked.iter().position(|b| b.attempt == attempt).expect("reserved branch");
		retained.push(blocked.swap_remove(index));
	}
	for mut branch in blocked {
		let started = std::time::Instant::now();
		let sent = tokio::time::timeout(branch.grace, branch.sender.send(data.clone()))
			.await
			.is_ok_and(|r| r.is_ok());
		branch.grace = branch.grace.saturating_sub(started.elapsed());
		if sent {
			retained.push(branch);
		}
	}
	*branches = retained;
	Ok(())
}

async fn cancellable<F: Future>(
	future: F,
	finish: &mut oneshot::Receiver<staging::Completion>,
	facts: &mut Option<staging::Completion>,
) -> s3s::S3Result<F::Output> {
	tokio::pin!(future);
	loop {
		tokio::select! {
			value=&mut future=>return Ok(value),
			value=&mut *finish,if facts.is_none()=>match value{Ok(value)=>*facts=Some(value),Err(_)=>return Err(s3s::s3_error!(RequestTimeout))}
		}
	}
}

fn part_body(reader: Arc<Reader>, length: u64, input: crate::sources::stream_body::InputStatus) -> ByteStream {
	let cancel = reader.cancel.subscribe();
	let stream = futures_util::stream::try_unfold((reader, length, cancel), |(reader, mut remaining, mut cancel)| async move {
		if remaining == 0 {
			return Ok::<_, std::io::Error>(None);
		}
		if *cancel.borrow() {
			return Err(crate::sources::stream_body::input_error("part_cancelled"));
		}
		let bytes = {
			let mut data = reader.data.lock().await;
			if data.pending.is_empty() {
				data.pending = tokio::select! {_=cancel.changed()=>return Err(crate::sources::stream_body::input_error("part_cancelled")),value=data.receiver.recv()=>value.ok_or_else(||crate::sources::stream_body::input_error("part_input_truncated"))?};
			}
			let count = data.pending.len().min(remaining as usize);
			data.pending.split_to(count)
		};
		remaining -= bytes.len() as u64;
		Ok(Some((hyper::body::Frame::data(bytes), (reader, remaining, cancel))))
	});
	ByteStream::from_body_1_x(crate::sources::stream_body::InputBody::new(StreamBody::new(stream), input))
}

async fn run(service: Arc<ObjectService>, mut worker: Worker) -> s3s::S3Result<VerifiedReplica> {
	let _pulse = staging::pulse(service.clone(), worker.lease.clone(), worker.attempt);
	let key = String::from_utf8(worker.lease.key.clone()).map_err(unavailable)?;
	let mut facts = None;
	let mut upload = None;
	let result: s3s::S3Result<VerifiedReplica> = async {
		let create = worker
			.source
			.native
			.client
			.create_multipart_upload()
			.bucket(&worker.source.native.descriptor.bucket)
			.key(&key)
			.set_content_type(worker.properties.content_type.clone())
			.set_content_encoding(worker.properties.content_encoding.clone())
			.set_content_disposition(worker.properties.content_disposition.clone())
			.set_cache_control(worker.properties.cache_control.clone())
			.set_metadata(Some(worker.properties.metadata.clone()))
			.send();
		let created = match cancellable(create, &mut worker.finish, &mut facts).await? {
			Ok(created) => created,
			Err(error) => {
				if super::native_failure::definitive(&error, error.code(), error.raw_response().map(|r| r.status().as_u16())) {
					settlement::rejected(
						&service,
						worker.attempt,
						worker.lease.dispatch_token,
						super::native_failure::safe_code(&error, error.code()),
					)
					.await?;
				}
				return Err(s3s::s3_error!(ServiceUnavailable));
			}
		};
		let id = created.upload_id.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
		upload = Some(id.clone());
		if !staging::created(&service, &worker.lease, worker.attempt, &id).await? {
			return Err(s3s::s3_error!(OperationAborted));
		}
		if let Some(ready) = worker.ready.take() {
			let _ = ready.send(());
		}
		let mut parts = Vec::new();
		let mut remaining = worker.length;
		while remaining > 0 {
			let size = remaining.min(PART);
			let number = parts.len() as i32 + 1;
			let input = crate::sources::stream_body::InputStatus::default();
			let part = worker
				.source
				.native
				.client
				.upload_part()
				.bucket(&worker.source.native.descriptor.bucket)
				.key(&key)
				.upload_id(&id)
				.part_number(number)
				.content_length(size as i64)
				.body(part_body(worker.reader.clone(), size, input.clone()))
				.customize()
				.mutate_request(move |request| request.add_extension(input.clone()))
				.send();
			let result = cancellable(part, &mut worker.finish, &mut facts).await?.map_err(unavailable)?;
			parts.push(
				CompletedPart::builder()
					.part_number(number)
					.e_tag(result.e_tag.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?)
					.build(),
			);
			remaining -= size;
		}
		let grant = match facts.take() {
			Some(facts) => facts,
			None => worker.finish.await.map_err(|_| s3s::s3_error!(BadDigest))?,
		};
		worker.lease = grant.lease;
		let conditions = grant.conditions;
		let facts = grant.facts;
		settlement::dispatch(&service, worker.attempt, worker.lease.dispatch_token).await?;
		let request = worker
			.source
			.native
			.client
			.complete_multipart_upload()
			.bucket(&worker.source.native.descriptor.bucket)
			.key(&key)
			.upload_id(&id)
			.set_if_match(conditions.if_match)
			.set_if_none_match(conditions.if_none_match)
			.multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(parts)).build());
		let result = worker.source.native.complete(request).await;
		let result = match result {
			Ok(result) => result,
			Err(error) => {
				if super::native_failure::definitive(&error, error.code(), error.raw_response().map(|r| r.status().as_u16())) {
					settlement::rejected(
						&service,
						worker.attempt,
						worker.lease.dispatch_token,
						super::native_failure::safe_code(&error, error.code()),
					)
					.await?;
				}
				return Err(s3s::s3_error!(ServiceUnavailable));
			}
		};
		let native_etag = result.e_tag.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
		let native_version = super::versions::native_identity(
			&service,
			worker.lease.operation,
			&worker.source,
			&key,
			result.version_id,
			&native_etag,
			facts.size,
		)
		.await?;
		let copy = VerifiedReplica {
			verification_token: None,
			attempt: worker.attempt,
			source: worker.source.id,
			native_version,
			native_etag,
			config_generation: worker.source.config,
			credential_generation: worker.source.credential,
		};
		state::completed(&service, &worker.lease, &facts, &copy).await?;
		settlement::ready(&service, worker.lease.operation).await?;
		Ok(copy)
	}
	.await;
	worker.reader.cancel.send_replace(true);
	if result.is_err()
		&& staging::begin_abort(&service, worker.attempt, worker.lease.dispatch_token)
			.await
			.unwrap_or(false)
		&& let Some(upload) = upload
	{
		let aborted = worker
			.source
			.native
			.client
			.abort_multipart_upload()
			.bucket(&worker.source.native.descriptor.bucket)
			.key(&key)
			.upload_id(upload)
			.send()
			.await;
		if aborted.is_ok() {
			let _ = staging::aborted(&service, worker.attempt, worker.lease.dispatch_token).await;
		}
	}
	result
}
