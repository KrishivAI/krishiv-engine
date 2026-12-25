// SPDX-License-Identifier: Apache-2.0
//! Addresses, TLS and the login: everything up to an open stream to a broker.

use std::fmt;
use std::hash::{BuildHasher as _, Hasher as _, RandomState};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::secret::SecretString;
use krishiv_store::egress::EgressScope;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

use crate::error::FlussError;

const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

/// A number that differs from call to call and from process to process. It is no secret.
pub(crate) fn random() -> u64 {
    RandomState::new().build_hasher().finish()
}

/// A host and a port.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Node {
    pub(crate) host: String,
    pub(crate) port: u16,
}

impl fmt::Display for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.host.contains(':') {
            write!(f, "[{}]:{}", self.host, self.port)
        } else {
            write!(f, "{}:{}", self.host, self.port)
        }
    }
}

/// The servers of a list such as `a:9123,b:9123`. Every address needs its port.
pub(crate) fn bootstrap(list: &str) -> Option<Vec<Node>> {
    let plain = |c: char| c.is_ascii_alphanumeric() || "-._:%".contains(c);
    list.split(',')
        .map(|address| {
            let (host, port) = split_address(address.trim())?;
            (!host.is_empty() && port != 0 && host.chars().all(plain)).then(|| Node {
                host: host.to_owned(),
                port,
            })
        })
        .collect()
}

/// What the client logs in with.
#[derive(Debug, Clone)]
pub(crate) enum Login {
    Nobody,
    /// SASL PLAIN.
    Plain {
        username: String,
        password: SecretString,
    },
    /// The client's certificate of the TLS connection.
    Certificate,
}

/// Certificates as PEM text.
#[derive(Debug, Clone, Default)]
pub(crate) struct Tls {
    /// The authorities to trust in place of the system's.
    pub(crate) ca: Option<String>,
    /// The client's certificate and its key.
    pub(crate) identity: Option<(String, SecretString)>,
}

/// A stream of bytes to a broker.
pub(crate) trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

/// Opens a stream to `node`, at an address that `scope` allows. The caller bounds the time.
pub(crate) async fn open(
    node: &Node,
    tls: Option<&Arc<ClientConfig>>,
    scope: &EgressScope,
) -> Result<Box<dyn Stream>, FlussError> {
    let io = |e: std::io::Error| FlussError::transport(&e);
    let found: Vec<IpAddr> = tokio::net::lookup_host((node.host.as_str(), node.port))
        .await
        .map_err(io)?
        .map(|address| address.ip())
        .collect();
    let allowed = scope
        .filter(&node.host, &found)
        .map_err(FlussError::Egress)?;
    // The addresses that were checked, not the name: a second lookup could give others.
    let addresses: Vec<SocketAddr> = allowed
        .into_iter()
        .map(|ip| SocketAddr::new(ip, node.port))
        .collect();
    let tcp = TcpStream::connect(&addresses[..]).await.map_err(io)?;
    tcp.set_nodelay(true).map_err(io)?;
    let Some(config) = tls else {
        return Ok(Box::new(tcp));
    };
    let name = ServerName::try_from(node.host.clone()).map_err(|e| FlussError::Client {
        reason: "the broker's name cannot stand in a certificate",
        detail: e.to_string(),
    })?;
    let stream = tokio_rustls::TlsConnector::from(Arc::clone(config))
        .connect(name, tcp)
        .await
        .map_err(io)?;
    Ok(Box::new(stream))
}

impl Tls {
    pub(crate) fn config(&self) -> Result<ClientConfig, FlussError> {
        fn unusable(e: impl std::fmt::Display) -> FlussError {
            FlussError::Client {
                reason: "the TLS settings or the certificates cannot be used",
                detail: e.to_string(),
            }
        }
        let certificates = |pem: &str| {
            CertificateDer::pem_slice_iter(pem.as_bytes())
                .collect::<Result<Vec<_>, _>>()
                .map_err(unusable)
        };
        let mut roots = RootCertStore::empty();
        match &self.ca {
            Some(ca) => {
                for certificate in certificates(ca)? {
                    roots.add(certificate).map_err(unusable)?;
                }
            }
            None => {
                roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            }
        }
        if roots.is_empty() {
            return Err(unusable("no certificate authority was found"));
        }
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(unusable)?
            .with_root_certificates(roots);
        match &self.identity {
            None => Ok(builder.with_no_client_auth()),
            Some((certificate, key)) => {
                // The parser's error could show a part of the key.
                let key = PrivateKeyDer::from_pem_slice(key.expose_secret().as_bytes())
                    .map_err(|_| unusable("the client's key is not a PEM private key"))?;
                builder
                    .with_client_auth_cert(certificates(certificate)?, key)
                    .map_err(unusable)
            }
        }
    }
}

/// The host and the port of `host:port`, where an IPv6 address stands in brackets.
pub(crate) fn split_address(address: &str) -> Option<(&str, u16)> {
    let (host, port) = address.rsplit_once(':')?;
    let host = match host.strip_prefix('[') {
        Some(inner) => inner.strip_suffix(']')?,
        None if host.contains(':') => return None,
        None => host,
    };
    let port = port.parse().ok().filter(|port| *port != 0)?;
    (!host.is_empty()).then_some((host, port))
}

/// The pause after failed attempt `attempt` (from 1): doubling, and between half and all of that, so that readers that
/// failed together do not come back together.
pub(crate) fn pause(attempt: u32) -> Duration {
    let full = FIRST_PAUSE
        .saturating_mul(1 << (attempt.saturating_sub(1)).min(10))
        .min(LONGEST_PAUSE);
    // A new `RandomState` is seeded differently each time.
    let random = u32::try_from(RandomState::new().build_hasher().finish() % 1000).unwrap_or(0);
    full / 2 + full * random / 2000
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(list: &str) -> Option<Vec<String>> {
        bootstrap(list).map(|nodes| nodes.iter().map(Node::to_string).collect())
    }

    #[test]
    fn a_list_names_its_servers() {
        let of = |nodes: &[&str]| Some(nodes.iter().map(|n| (*n).to_owned()).collect());
        assert_eq!(nodes("a:1, b.c:2"), of(&["a:1", "b.c:2"]));
        assert_eq!(nodes("[::1]:7"), of(&["[::1]:7"]));
        for bad in ["", "a", "a:1,", "a:0", "u@a:1", "a/b:1", "fluss://a:1"] {
            assert_eq!(nodes(bad), None, "{bad}");
        }
    }

    #[test]
    fn the_pause_grows_and_has_an_end() {
        for (attempt, full) in [(1, 200), (2, 400), (5, 3200), (6, 5000), (90, 5000)] {
            let full = Duration::from_millis(full);
            let pause = pause(attempt);
            assert!(pause >= full / 2 && pause <= full, "{attempt}: {pause:?}");
        }
    }

    #[test]
    fn a_damaged_key_is_refused_without_its_text() {
        let tls = Tls {
            ca: None,
            identity: Some((
                String::new(),
                SecretString::from("BEGIN hunter2".to_owned()),
            )),
        };
        let error = tls.config().unwrap_err();
        assert!(!format!("{error:?}{}", error.log_detail()).contains("hunter2"));
    }
}
