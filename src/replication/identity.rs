use super::journal::Context;
use crate::runtime::config::PeerConfig;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Request, Status};
use uuid::Uuid;

pub fn dns(installation: Uuid, site: Uuid) -> String {
	format!("s{}.i{}.peer.s3-hydra.invalid", site.simple(), installation.simple())
}

struct Reservation {
	_rpc: OwnedSemaphorePermit,
	_memory: OwnedSemaphorePermit,
}
#[derive(Clone)]
pub struct Authenticated {
	pub site: Uuid,
	_reservation: Arc<Reservation>,
}
#[derive(Clone)]
pub struct Gate {
	pub context: Context,
	pub sites: Arc<Vec<Uuid>>,
	pub rpc: Arc<Semaphore>,
	pub memory: Arc<Semaphore>,
}
impl Gate {
	pub fn new(context: Context, config: &PeerConfig) -> Self {
		Self {
			context,
			sites: Arc::new(config.sites.iter().map(|s| s.id).collect()),
			rpc: Arc::new(Semaphore::new(config.concurrent_rpcs)),
			memory: Arc::new(Semaphore::new(config.metadata_memory_bytes)),
		}
	}
	/// Runs before prost decoding. The Arc guard stays in the handler until completion.
	pub fn intercept(&self, mut request: Request<()>) -> Result<Request<()>, Status> {
		let site = request
			.metadata()
			.get("x-s3-hydra-site-id")
			.and_then(|v| v.to_str().ok())
			.and_then(|v| Uuid::parse_str(v).ok())
			.filter(|id| *id != self.context.site && self.sites.contains(id))
			.ok_or_else(|| Status::unauthenticated("PEER_IDENTITY_REQUIRED"))?;
		let certs = request.peer_certs().ok_or_else(|| Status::unauthenticated("MTLS_REQUIRED"))?;
		let cert = certs.first().ok_or_else(|| Status::unauthenticated("MTLS_REQUIRED"))?;
		let cert = webpki::EndEntityCert::try_from(cert).map_err(|_| Status::unauthenticated("CERTIFICATE_INVALID"))?;
		let expected = dns(self.context.installation, site);
		let name = rustls::pki_types::ServerName::try_from(expected.clone()).map_err(|_| Status::unauthenticated("CERTIFICATE_IDENTITY_INVALID"))?;
		cert.verify_is_valid_for_subject_name(&name)
			.map_err(|_| Status::unauthenticated("CERTIFICATE_IDENTITY_MISMATCH"))?;
		if !cert.valid_dns_names().eq(std::iter::once(expected.as_str())) {
			return Err(Status::unauthenticated("EXACT_SAN_REQUIRED"));
		}
		let rpc = self.rpc.clone().try_acquire_owned().map_err(|_| Status::resource_exhausted("PEER_RPC_LIMIT"))?;
		let memory = self
			.memory
			.clone()
			.try_acquire_many_owned(16 * 1024 * 1024)
			.map_err(|_| Status::resource_exhausted("PEER_METADATA_LIMIT"))?;
		request.extensions_mut().insert(Authenticated {
			site,
			_reservation: Arc::new(Reservation { _rpc: rpc, _memory: memory }),
		});
		Ok(request)
	}
}
pub fn authenticated<T>(request: &Request<T>) -> Result<Authenticated, Status> {
	request
		.extensions()
		.get::<Authenticated>()
		.cloned()
		.ok_or_else(|| Status::unauthenticated("MTLS_REQUIRED"))
}
