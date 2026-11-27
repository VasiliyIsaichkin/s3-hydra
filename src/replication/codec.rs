use super::wire;
use bytes::Buf;
use prost::Message;
use std::marker::PhantomData;
use tonic::codec::{Codec, DecodeBuf, Decoder};
use tonic_prost::ProstCodec;

pub trait Bounds {
	fn preflight(bytes: &[u8]) -> Result<(), wire::Invalid> {
		if bytes.len() > wire::MAX_MESSAGE {
			return Err(wire::Invalid("MESSAGE_SIZE_LIMIT"));
		}
		Ok(())
	}
}
macro_rules! plain { ($($name:ident),* $(,)?) => { $(impl Bounds for super::$name {})* }; }
plain!(
	HelloRequest,
	HelloResponse,
	HeartbeatRequest,
	HeartbeatResponse,
	InFlightNotice,
	NoticeAccepted,
	BatchResult,
	JournalRequest,
	SnapshotRequest,
	SnapshotReadRequest,
	RecoveryControlResponse
);
impl Bounds for super::RecoveryControlRequest {
	fn preflight(bytes: &[u8]) -> Result<(), wire::Invalid> {
		if bytes.len() > wire::MAX_MESSAGE {
			return Err(wire::Invalid("MESSAGE_SIZE_LIMIT"));
		}
		let mut fields = [0u8; 18];
		wire::fields(bytes, |tag, kind, data| {
			if tag <= 17 {
				fields[tag as usize] += 1;
				if fields[tag as usize] > 1 {
					return Err(wire::Invalid("RECOVERY_FIELD_LIMIT"));
				}
			}
			if tag == 12 {
				if kind != 2 {
					return Err(wire::Invalid("RECOVERY_BATCH_FORMAT"));
				}
				super::EventBatch::preflight(data)?;
			}
			Ok(())
		})
	}
}
impl Bounds for super::SnapshotChunk {
	fn preflight(bytes: &[u8]) -> Result<(), wire::Invalid> {
		if bytes.len() > 512 * 1024 {
			return Err(wire::Invalid("MESSAGE_SIZE_LIMIT"));
		}
		let mut counts = [0u32; 9];
		wire::fields(bytes, |tag, kind, data| {
			if tag <= 8 {
				let count = &mut counts[tag as usize];
				*count += 1;
				let max = if matches!(tag, 3 | 6) { 1000 } else { 1 };
				if *count > max {
					return Err(wire::Invalid("SNAPSHOT_FIELD_LIMIT"));
				}
			}
			if tag == 3 && (kind != 2 || data.is_empty() || data.len() > wire::MAX_EVENT) || tag == 6 && (kind != 2 || data.len() > 8192) {
				return Err(wire::Invalid("SNAPSHOT_RECORD_SIZE"));
			}
			Ok(())
		})
	}
}
impl Bounds for super::SnapshotManifest {
	fn preflight(bytes: &[u8]) -> Result<(), wire::Invalid> {
		if bytes.len() > wire::MAX_MESSAGE {
			return Err(wire::Invalid("MESSAGE_SIZE_LIMIT"));
		}
		let mut counts = [0u32; 21];
		wire::fields(bytes, |tag, _, data| {
			if tag <= 20 {
				let n = &mut counts[tag as usize];
				*n += 1;
				if *n > if matches!(tag, 10 | 13) { 32 } else { 1 } {
					return Err(wire::Invalid("SNAPSHOT_MANIFEST_FIELD_LIMIT"));
				}
			}
			if tag == 10 && data.len() > 128 || tag == 13 && data.len() > 256 {
				return Err(wire::Invalid("SNAPSHOT_MANIFEST_SIZE"));
			}
			Ok(())
		})
	}
}
impl Bounds for super::EventBatch {
	fn preflight(bytes: &[u8]) -> Result<(), wire::Invalid> {
		wire::batch_bounds(bytes)
	}
}
impl Bounds for super::JournalResult {
	fn preflight(bytes: &[u8]) -> Result<(), wire::Invalid> {
		wire::journal_bounds(bytes)
	}
}

pub struct BoundedCodec<T, U>(PhantomData<(T, U)>);
impl<T, U> Default for BoundedCodec<T, U> {
	fn default() -> Self {
		Self(PhantomData)
	}
}
pub struct BoundedDecoder<D> {
	inner: D,
}
impl<T, U> Codec for BoundedCodec<T, U>
where
	T: Message + Send + 'static,
	U: Message + Default + Bounds + Send + 'static,
{
	type Encode = T;
	type Decode = U;
	type Encoder = <ProstCodec<T, U> as Codec>::Encoder;
	type Decoder = BoundedDecoder<<ProstCodec<T, U> as Codec>::Decoder>;
	fn encoder(&mut self) -> Self::Encoder {
		ProstCodec::<T, U>::default().encoder()
	}
	fn decoder(&mut self) -> Self::Decoder {
		BoundedDecoder {
			inner: ProstCodec::<T, U>::default().decoder(),
		}
	}
}
impl<D> Decoder for BoundedDecoder<D>
where
	D: Decoder<Error = tonic::Status>,
	D::Item: Bounds,
{
	type Item = D::Item;
	type Error = tonic::Status;
	fn decode(&mut self, bytes: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
		Self::Item::preflight(bytes.chunk()).map_err(|e| tonic::Status::resource_exhausted(e.0))?;
		self.inner.decode(bytes)
	}
}
