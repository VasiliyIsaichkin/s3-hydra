use rustls::{
	DigitallySignedStruct, SignatureScheme,
	client::{
		WebPkiServerVerifier,
		danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
	},
	pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject},
};
use std::sync::Arc;

/// Keep the standard chain/time/signature verifier; additionally disallow a
/// wildcard certificate from representing another installation or site.
#[derive(Debug)]
pub struct ExactServer {
	inner: Arc<WebPkiServerVerifier>,
	expected: String,
}
impl ExactServer {
	pub fn new(ca: &[u8], expected: String) -> std::io::Result<Arc<Self>> {
		let mut roots = rustls::RootCertStore::empty();
		for cert in CertificateDer::pem_slice_iter(ca) {
			roots.add(cert.map_err(std::io::Error::other)?).map_err(std::io::Error::other)?;
		}
		let inner = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), Arc::new(rustls::crypto::ring::default_provider()))
			.build()
			.map_err(std::io::Error::other)?;
		Ok(Arc::new(Self { inner, expected }))
	}
}
impl ServerCertVerifier for ExactServer {
	fn verify_server_cert(
		&self,
		end: &CertificateDer<'_>,
		intermediates: &[CertificateDer<'_>],
		name: &ServerName<'_>,
		ocsp: &[u8],
		now: UnixTime,
	) -> Result<ServerCertVerified, rustls::Error> {
		let checked = self.inner.verify_server_cert(end, intermediates, name, ocsp, now)?;
		let parsed = webpki::EndEntityCert::try_from(end).map_err(|_| rustls::Error::InvalidCertificate(rustls::CertificateError::BadEncoding))?;
		if !parsed.valid_dns_names().eq(std::iter::once(self.expected.as_str())) {
			return Err(rustls::Error::InvalidCertificate(rustls::CertificateError::NotValidForName));
		}
		Ok(checked)
	}
	fn verify_tls12_signature(&self, message: &[u8], cert: &CertificateDer<'_>, dss: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
		self.inner.verify_tls12_signature(message, cert, dss)
	}
	fn verify_tls13_signature(&self, message: &[u8], cert: &CertificateDer<'_>, dss: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
		self.inner.verify_tls13_signature(message, cert, dss)
	}
	fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
		self.inner.supported_verify_schemes()
	}
}
