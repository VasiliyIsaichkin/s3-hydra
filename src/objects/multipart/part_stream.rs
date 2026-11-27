use super::{
	super::{ObjectService, model::unavailable},
	part_receipts,
	part_state::{Destination, Facts, Write},
};
use aws_sdk_s3::{error::ProvideErrorMetadata, primitives::ByteStream};
use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::StreamBody;
use s3s::S3Result;
use std::sync::{Arc, OnceLock};
use tokio::sync::{Mutex, OwnedSemaphorePermit, mpsc};
use uuid::Uuid;

// A short setup/transport scheduling pause must not discard an entire MPU.
// All optional queues share this deadline; memory stays bounded by their slots.
const SECONDARY_GRACE: std::time::Duration = std::time::Duration::from_secs(1);

pub struct Lifetime {
	pub _credits: OwnedSemaphorePermit,
	pub _slot: OwnedSemaphorePermit,
}
pub struct Chunk {
	pub bytes: Bytes,
	pub _permit: OwnedSemaphorePermit,
	pub _life: Arc<Lifetime>,
}
impl AsRef<[u8]> for Chunk {
	fn as_ref(&self) -> &[u8] {
		&self.bytes
	}
}
pub struct Branch {
	pub sender: mpsc::Sender<Bytes>,
	pub id: Uuid,
}

pub async fn start(
	service: Arc<ObjectService>,
	w: Write,
	targets: Vec<Destination>,
	facts: Arc<OnceLock<Facts>>,
	life: Arc<Lifetime>,
) -> (Vec<Branch>, mpsc::Receiver<bool>) {
	let (out, results) = mpsc::channel(targets.len());
	let mut branches = Vec::new();
	for target in targets {
		let (sender, receiver) = mpsc::channel(service.queue_chunks);
		branches.push(Branch { sender, id: target.source.id });
		let service2 = service.clone();
		let w = w.clone();
		let facts = facts.clone();
		let result = out.clone();
		let life = life.clone();
		service
			.spawn_native(async move {
				let _life = life;
				let dispatched = super::part_state::dispatch(&service2, &w, &target.source).await;
				let outcome = if dispatched.is_err() {
					Err((true, "DispatchDenied".to_owned()))
				} else {
					let input = crate::sources::stream_body::InputStatus::default();
					let body = body(receiver, w.length as u64, input.clone());
					let client = if w.checksum.is_some() {
						target.source.native.checksum_client()
					} else {
						target.source.native.client.clone()
					};
					match client
						.upload_part()
						.bucket(&target.source.native.descriptor.bucket)
						.key(&w.key)
						.upload_id(&target.upload)
						.part_number(w.number)
						.content_length(w.length)
						.set_checksum_algorithm(w.checksum.as_ref().map(|c| aws_sdk_s3::types::ChecksumAlgorithm::from(c.algorithm.name())))
						.body(body)
						.customize()
						.mutate_request(move |request| request.add_extension(input.clone()))
						.send()
						.await
					{
						Ok(reply) => reply.e_tag.filter(|s| !s.is_empty()).ok_or((false, "MissingPartEtag".to_owned())),
						Err(error) => {
							let known = super::super::native_failure::definitive(&error, error.code(), error.raw_response().map(|r| r.status().as_u16()));
							let code = if !known && error.code().is_none() {
								"TransportOutcomeUnknown"
							} else {
								super::super::native_failure::safe_code(&error, error.code())
							};
							Err((known, code.to_owned()))
						}
					}
				};
				let verified = part_receipts::record(&service2, &w, target.source.id, outcome, facts.get())
					.await
					.unwrap_or(false);
				let _ = result.send(verified).await;
			})
			.await;
	}
	(branches, results)
}

fn body(receiver: mpsc::Receiver<Bytes>, length: u64, input: crate::sources::stream_body::InputStatus) -> ByteStream {
	let receiver = Arc::new(Mutex::new(receiver));
	let stream = futures_util::stream::try_unfold((receiver, length), |(receiver, remaining)| async move {
		if remaining == 0 {
			return Ok::<_, std::io::Error>(None);
		}
		let bytes = tokio::time::timeout(std::time::Duration::from_secs(5), receiver.lock().await.recv())
			.await
			.map_err(|_| crate::sources::stream_body::input_error("part_input_timeout"))?
			.ok_or_else(|| crate::sources::stream_body::input_error("part_input_truncated"))?;
		if bytes.len() as u64 > remaining {
			return Err(crate::sources::stream_body::input_error("part_length_mismatch"));
		}
		let remaining = remaining - bytes.len() as u64;
		Ok(Some((hyper::body::Frame::data(bytes), (receiver, remaining))))
	});
	ByteStream::from_body_1_x(crate::sources::stream_body::InputBody::new(
		crate::sources::stream_body::SizedBody::new(StreamBody::new(stream), length),
		input,
	))
}

pub async fn distribute(branches: &mut Vec<Branch>, bytes: Bytes) -> S3Result<()> {
	let mut active = Vec::new();
	let mut blocked = Vec::new();
	for branch in branches.drain(..) {
		match branch.sender.try_send(bytes.clone()) {
			Ok(()) => active.push(branch),
			Err(mpsc::error::TrySendError::Full(_)) => blocked.push(branch),
			Err(_) => {}
		}
	}
	if active.is_empty() {
		let mut waiting = futures_util::stream::FuturesUnordered::new();
		for branch in &blocked {
			let sender = branch.sender.clone();
			let id = branch.id;
			waiting.push(async move { sender.reserve_owned().await.map(|permit| (id, permit)) });
		}
		let accepted = tokio::time::timeout(std::time::Duration::from_secs(5), async {
			while let Some(result) = waiting.next().await {
				if let Ok(value) = result {
					return Some(value);
				}
			}
			None
		})
		.await
		.map_err(unavailable)?
		.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
		accepted.1.send(bytes.clone());
		let index = blocked.iter().position(|b| b.id == accepted.0).expect("reserved source");
		active.push(blocked.swap_remove(index));
	}
	let deadline = tokio::time::Instant::now() + SECONDARY_GRACE;
	let mut waiting = futures_util::stream::FuturesUnordered::new();
	for branch in blocked {
		let bytes = bytes.clone();
		waiting.push(async move {
			let accepted = match tokio::time::timeout_at(deadline, branch.sender.send(bytes)).await {
				Ok(Ok(())) => true,
				Err(_) => {
					eprintln!(
						"{}",
						serde_json::json!({"event":"multipart_branch_queue_timeout","sourceId":branch.id,"graceMs":SECONDARY_GRACE.as_millis()})
					);
					false
				}
				Ok(Err(_)) => false,
			};
			accepted.then_some(branch)
		});
	}
	while let Some(branch) = waiting.next().await {
		if let Some(branch) = branch {
			active.push(branch);
		}
	}
	*branches = active;
	Ok(())
}
