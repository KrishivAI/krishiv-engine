// SPDX-License-Identifier: Apache-2.0
//! The client certificate trust of a server with programs (MCP-E3,
//! `design/0.3.3-MCP-E3-certificate-session-open.md` §4 rule 1): the ordinary client CA
//! (`krishiv.auth.clientCa`) and a second one that signs programs only
//! (`krishiv.auth.program.clientCa`).
//!
//! The handshake accepts a chain to either; [`ProgramTrust`] then tells which. A certificate
//! that chains to the program CA is a program, never a user or service principal. Whatever
//! cannot be told apart is refused, never taken for an ordinary certificate.

use std::path::Path;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::server::danger::ClientCertVerifier;
use rustls::{CertificateError, RootCertStore};

use super::mtls::{CLIENT_CA_KEY, MtlsConfig, PROGRAM_CA_KEY};
use super::secret_ref::{invalid, read_public_file};
use super::tls::MAX_CERT_FILE_BYTES;

/// What a verified client certificate is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CertificateClass {
    /// It chains to the program CA.
    Program,
    /// It does not: a user or a service principal of the ordinary client CA.
    Ordinary,
    /// It cannot be told: it is damaged, or it reaches the program CA but is not valid now (it
    /// expired while its connection stayed open).
    Unclear,
}

/// Verifies a client certificate against the program CA alone.
#[derive(Debug)]
pub(super) struct ProgramTrust {
    verifier: Arc<dyn ClientCertVerifier>,
}

impl ProgramTrust {
    /// The program CA of `mtls`, `None` when it has none.
    ///
    /// # Errors
    /// As [`client_roots`].
    pub(super) fn new(mtls: &MtlsConfig) -> Result<Option<Self>, KrishivError> {
        let Some(path) = &mtls.program_ca else {
            return Ok(None);
        };
        // Both files, so a CA in both is refused here too, whichever is built first.
        client_roots(mtls)?;
        let roots = Arc::new(read_roots(PROGRAM_CA_KEY, path)?);
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier = WebPkiClientVerifier::builder_with_provider(roots, provider)
            .build()
            .map_err(|e| invalid(PROGRAM_CA_KEY, &shown(path), &e.to_string()))?;
        Ok(Some(Self { verifier }))
    }

    /// What the certificate `leaf` is, with the `intermediates` its client sent (DER).
    pub(super) fn classify(&self, leaf: &[u8], intermediates: &[Arc<[u8]>]) -> CertificateClass {
        self.classify_at(leaf, intermediates, UnixTime::now())
    }

    fn classify_at(
        &self,
        leaf: &[u8],
        intermediates: &[Arc<[u8]>],
        now: UnixTime,
    ) -> CertificateClass {
        let chain: Vec<CertificateDer<'_>> = intermediates
            .iter()
            .map(|c| CertificateDer::from(c.as_ref()))
            .collect();
        match self
            .verifier
            .verify_client_cert(&CertificateDer::from(leaf), &chain, now)
        {
            Ok(_) => CertificateClass::Program,
            Err(rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer)) => {
                CertificateClass::Ordinary
            }
            Err(_) => CertificateClass::Unclear,
        }
    }
}

/// The CA certificates the handshake accepts: the ordinary client CA and, if set, the program
/// CA. `None` without an ordinary one.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` when a file cannot be read, holds no usable certificate, or
/// the two share a CA. Sharing is by subject name or key, not by bytes: a reissued CA is the same
/// CA, and certificates it signed would be programs and ordinary ones at once.
pub(super) fn client_roots(mtls: &MtlsConfig) -> Result<Option<RootCertStore>, KrishivError> {
    let Some(ca) = &mtls.client_ca else {
        return Ok(None);
    };
    let mut roots = read_roots(CLIENT_CA_KEY, ca)?;
    if let Some(path) = &mtls.program_ca {
        let programs = read_roots(PROGRAM_CA_KEY, path)?;
        let shared = programs.roots.iter().any(|p| {
            roots.roots.iter().any(|r| {
                r.subject == p.subject || r.subject_public_key_info == p.subject_public_key_info
            })
        });
        if shared {
            return Err(invalid(
                PROGRAM_CA_KEY,
                &shown(path),
                "shares a CA (the same name or key) with krishiv.auth.clientCa; programs need a \
                 CA of their own",
            ));
        }
        roots.roots.extend(programs.roots);
    }
    Ok(Some(roots))
}

/// The CA certificates of the PEM file `path`, the value of `key`.
fn read_roots(key: &str, path: &Path) -> Result<RootCertStore, KrishivError> {
    let pem = read_public_file(key, path, MAX_CERT_FILE_BYTES)?;
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(&pem) {
        let cert = cert.map_err(|_| invalid(key, &shown(path), "not a PEM certificate file"))?;
        roots.add(cert).map_err(|e| {
            invalid(
                key,
                &shown(path),
                &format!("not a usable CA certificate: {e}"),
            )
        })?;
    }
    if roots.is_empty() {
        return Err(invalid(key, &shown(path), "holds no certificate"));
    }
    Ok(roots)
}

fn shown(path: &Path) -> String {
    format!("file:{}", path.display())
}
