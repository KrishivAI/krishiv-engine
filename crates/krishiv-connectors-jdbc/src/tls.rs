// SPDX-License-Identifier: Apache-2.0
//! Switches a bare socket to TLS (design 1.2 and 1.3).
//!
//! The connector asks and shakes hands itself, so that the streams over TLS start at the startup packet.

use std::io;
use std::sync::Arc;

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use crate::url::SslMode;

/// `SSLRequest`: its own length, 8, then the code 80877103.
const REQUEST: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];

/// Whether the server will speak TLS on `stream`, on which nothing has been sent yet.
///
/// # Errors
/// When the stream fails or closes, when the answer is not `S` or `N`, or when more arrived behind it:
/// those bytes are plaintext, and must never be read as part of the encrypted conversation.
pub async fn request_tls<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S) -> io::Result<bool> {
    stream.write_all(&REQUEST).await?;
    stream.flush().await?;
    let mut answer = [0; 2];
    let n = stream.read(&mut answer).await?;
    match (n, answer[0]) {
        (0, _) => Err(io::ErrorKind::UnexpectedEof.into()),
        (1, b'S') => Ok(true),
        (1, b'N') => Ok(false),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the server's answer to the TLS request is not a lone S or N",
        )),
    }
}

/// How much of the server's certificate is checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Check {
    /// Nothing: whoever answers is accepted.
    Nothing,
    /// The certificate chains to one of the roots.
    Issuer,
    /// It chains to one of the roots and is for the host that was asked for.
    IssuerAndName,
}

impl Check {
    /// What `sslmode` asks to check, `None` when it asks for no TLS at all.
    #[must_use]
    pub fn of(mode: SslMode) -> Option<Self> {
        match mode {
            SslMode::Disable => None,
            SslMode::Allow | SslMode::Prefer | SslMode::Require => Some(Self::Nothing),
            SslMode::VerifyCa => Some(Self::Issuer),
            SslMode::VerifyFull => Some(Self::IssuerAndName),
        }
    }
}

/// Why TLS could not be set up from what was given.
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    /// The certificate is to be checked and no usable root was given.
    #[error("checking the server's certificate needs root certificates in PEM form (sslrootcert)")]
    NoRoots,
    /// The TLS library refused the setup.
    #[error("TLS could not be set up: {0}")]
    Setup(String),
}

fn setup(error: impl std::fmt::Display) -> TlsError {
    TlsError::Setup(error.to_string())
}

/// The client side of TLS that checks what `check` says against the roots in `pem`, and those this
/// machine trusts when `system` is set.
///
/// # Errors
/// [`TlsError`].
pub fn client_config(
    check: Check,
    pem: &[u8],
    system: bool,
) -> Result<Arc<ClientConfig>, TlsError> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let webpki = if check == Check::Nothing {
        None
    } else {
        let mut roots = RootCertStore::empty();
        for certificate in CertificateDer::pem_slice_iter(pem) {
            roots
                .add(certificate.map_err(|_| TlsError::NoRoots)?)
                .map_err(|_| TlsError::NoRoots)?;
        }
        if system {
            // A certificate the machine lists and rustls cannot read is passed over, as elsewhere.
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        }
        if roots.is_empty() {
            return Err(TlsError::NoRoots);
        }
        let verifier =
            WebPkiServerVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider))
                .build()
                .map_err(setup)?;
        Some(verifier)
    };
    let config = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(setup)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Verifier {
            check,
            webpki,
            provider,
        }))
        .with_no_client_auth();
    Ok(Arc::new(config))
}

/// The handshake on a stream whose server answered `S`. `host` is the name the URL gives.
///
/// # Errors
/// When the handshake fails, the certificate check included.
pub async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    config: Arc<ClientConfig>,
    host: &str,
) -> io::Result<TlsStream<S>> {
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    let name = ServerName::try_from(host.to_owned())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    TlsConnector::from(config).connect(name, stream).await
}

#[derive(Debug)]
struct Verifier {
    check: Check,
    /// Absent when nothing is checked.
    webpki: Option<Arc<WebPkiServerVerifier>>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let Some(webpki) = &self.webpki else {
            return Ok(ServerCertVerified::assertion());
        };
        match webpki.verify_server_cert(end_entity, intermediates, server_name, ocsp, now) {
            // The name is judged after the chain, so this error means the chain passed.
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) if self.check == Check::Issuer => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let algorithms = &self.provider.signature_verification_algorithms;
        verify_tls12_signature(message, cert, dss, algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let algorithms = &self.provider.signature_verification_algorithms;
        verify_tls13_signature(message, cert, dss, algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
#[path = "tls_tests.rs"]
mod tests;
