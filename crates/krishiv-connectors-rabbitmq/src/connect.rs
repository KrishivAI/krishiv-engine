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

use crate::error::RabbitError;

const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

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

/// Which of the broker's two protocols an address speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wire {
    /// AMQP 0.9.1: queues and the sink.
    Amqp,
    /// The stream protocol.
    Stream,
}

/// The nodes of `amqp://a:5672,b:5672`, `amqps://…`, `rabbitmq-stream://…` or `rabbitmq-stream+tls://…`, whether they
/// want TLS, and the protocol. None when it is no such address.
pub(crate) fn service_url(url: &str) -> Option<(Vec<Node>, bool, Wire)> {
    let (scheme, rest) = url.split_once("://")?;
    let (tls, default, wire) = match scheme {
        "amqp" => (false, 5672, Wire::Amqp),
        "amqps" => (true, 5671, Wire::Amqp),
        "rabbitmq-stream" => (false, 5552, Wire::Stream),
        "rabbitmq-stream+tls" => (true, 5551, Wire::Stream),
        _ => return None,
    };
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    let node = |address: &str| {
        let bare = !address.contains(':') || address.ends_with(']');
        let with_port = if bare {
            format!("{address}:{default}")
        } else {
            address.to_owned()
        };
        let (host, port) = split_address(&with_port)?;
        let plain = |c: char| c.is_ascii_alphanumeric() || "-._:%".contains(c);
        host.chars().all(plain).then(|| Node {
            host: host.to_owned(),
            port,
        })
    };
    let nodes = rest.split(',').map(node).collect::<Option<Vec<_>>>()?;
    Some((nodes, tls, wire))
}

/// What the client logs in with.
#[derive(Debug, Clone)]
pub(crate) struct Login {
    pub(crate) user: Option<String>,
    pub(crate) password: Option<SecretString>,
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
) -> Result<Box<dyn Stream>, RabbitError> {
    let io = |e: std::io::Error| RabbitError::transport(&e);
    // Some names have a fixed address and are never a server: refused before the lookup.
    scope
        .check_redirect(&node.host)
        .map_err(RabbitError::Egress)?;
    let found: Vec<IpAddr> = tokio::net::lookup_host((node.host.as_str(), node.port))
        .await
        .map_err(io)?
        .map(|address| address.ip())
        .collect();
    let allowed = scope
        .filter(&node.host, &found)
        .map_err(RabbitError::Egress)?;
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
    let name = ServerName::try_from(node.host.clone()).map_err(|e| RabbitError::Client {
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
    pub(crate) fn config(&self) -> Result<ClientConfig, RabbitError> {
        fn unusable(e: impl std::fmt::Display) -> RabbitError {
            RabbitError::Client {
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

/// If a PEM text has at least one certificate and no damaged one.
pub(crate) fn holds_certificates(pem: &str) -> bool {
    let mut found = CertificateDer::pem_slice_iter(pem.as_bytes()).peekable();
    found.peek().is_some() && found.all(|certificate| certificate.is_ok())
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
    use krishiv_store::egress::{EgressPolicy, EgressRefusal, PrivateAddresses, ProviderEndpoints};

    fn nodes(url: &str) -> Option<(Vec<String>, bool)> {
        service_url(url).map(|(nodes, tls, _)| (nodes.iter().map(Node::to_string).collect(), tls))
    }

    #[test]
    fn a_service_url_names_its_brokers() {
        let of = |nodes: &[&str], tls| Some((nodes.iter().map(|n| (*n).to_owned()).collect(), tls));
        assert_eq!(nodes("amqp://a:1,b"), of(&["a:1", "b:5672"], false));
        assert_eq!(nodes("amqps://a.b/"), of(&["a.b:5671"], true));
        assert_eq!(
            nodes("amqp://[::1]:7,[::2]"),
            of(&["[::1]:7", "[::2]:5672"], false)
        );
        assert_eq!(nodes("rabbitmq-stream://a"), of(&["a:5552"], false));
        assert_eq!(nodes("rabbitmq-stream+tls://a"), of(&["a:5551"], true));
        for bad in [
            "a:1",
            "http://a",
            "amqp://",
            "amqp://a,",
            "amqp://a:0",
            "amqp://u@a:1",
            "amqp://a/b",
        ] {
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

    #[tokio::test]
    async fn a_reserved_host_name_is_not_a_server() {
        let deny = EgressPolicy::new(
            PrivateAddresses::Deny,
            Vec::new(),
            ProviderEndpoints::from_env(|_| None),
        );
        let scope = Arc::new(deny).scope(Vec::<String>::new());
        let node = service_url("amqp://metadata.google.internal:5672")
            .unwrap()
            .0
            .remove(0);
        let refused = open(&node, None, &scope).await.err();
        assert!(
            matches!(
                refused,
                Some(RabbitError::Egress(EgressRefusal::PrivateAddress))
            ),
            "{refused:?}"
        );
    }
}
