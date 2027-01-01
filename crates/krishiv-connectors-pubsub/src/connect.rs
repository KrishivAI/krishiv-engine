// SPDX-License-Identifier: Apache-2.0
//! Addresses and TLS: everything up to an open stream to the service.

use std::fmt;
use std::hash::{BuildHasher as _, Hasher as _, RandomState};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use krishiv_store::egress::EgressScope;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

use crate::error::PubsubError;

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

/// The node of `https://host[:port]` or `http://host[:port]`, and whether it wants TLS. None when it is no such address.
pub(crate) fn endpoint(url: &str) -> Option<(Node, bool)> {
    let (scheme, rest) = url.split_once("://")?;
    let (tls, default) = match scheme {
        "http" => (false, 80),
        "https" => (true, 443),
        _ => return None,
    };
    let address = rest.strip_suffix('/').unwrap_or(rest);
    let bare = !address.contains(':') || address.ends_with(']');
    let with_port = if bare {
        format!("{address}:{default}")
    } else {
        address.to_owned()
    };
    let (host, port) = split_address(&with_port)?;
    let plain = |c: char| c.is_ascii_alphanumeric() || "-._:".contains(c);
    let node = host.chars().all(plain).then(|| Node {
        host: host.to_owned(),
        port,
    })?;
    Some((node, tls))
}

/// A stream of bytes to the service.
pub(crate) trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

/// Opens a stream to `node`, at an address that `scope` allows. The caller bounds the time.
pub(crate) async fn open(
    node: &Node,
    tls: Option<&Arc<ClientConfig>>,
    scope: &EgressScope,
) -> Result<Box<dyn Stream>, PubsubError> {
    let io = |e: std::io::Error| PubsubError::transport(&e);
    // Some names have a fixed address and are never a server: refused before the lookup.
    scope
        .check_redirect(&node.host)
        .map_err(PubsubError::Egress)?;
    let found: Vec<IpAddr> = tokio::net::lookup_host((node.host.as_str(), node.port))
        .await
        .map_err(io)?
        .map(|address| address.ip())
        .collect();
    let allowed = scope
        .filter(&node.host, &found)
        .map_err(PubsubError::Egress)?;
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
    let name = ServerName::try_from(node.host.clone()).map_err(|e| PubsubError::Client {
        reason: "the server's name cannot stand in a certificate",
        detail: e.to_string(),
    })?;
    let stream = tokio_rustls::TlsConnector::from(Arc::clone(config))
        .connect(name, tcp)
        .await
        .map_err(io)?;
    Ok(Box::new(stream))
}

/// TLS with the system's certificate authorities, for HTTP/2.
pub(crate) fn tls() -> Result<ClientConfig, PubsubError> {
    fn unusable(e: impl fmt::Display) -> PubsubError {
        PubsubError::Client {
            reason: "the system's certificate authorities cannot be used",
            detail: e.to_string(),
        }
    }
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    if roots.is_empty() {
        return Err(unusable("no certificate authority was found"));
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(unusable)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(config)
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

    #[test]
    fn an_endpoint_names_one_server() {
        let of = |url: &str| endpoint(url).map(|(node, tls)| (node.to_string(), tls));
        let some = |node: &str, tls| Some((node.to_owned(), tls));
        assert_eq!(
            of("https://pubsub.googleapis.com"),
            some("pubsub.googleapis.com:443", true)
        );
        assert_eq!(of("http://localhost:8085/"), some("localhost:8085", false));
        assert_eq!(of("http://[::1]"), some("[::1]:80", false));
        for bad in [
            "a:1",
            "pubsub://a",
            "https://",
            "https://a:0",
            "https://u@a",
            "https://a/b",
            "https://a,b",
        ] {
            assert_eq!(of(bad), None, "{bad}");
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

    #[tokio::test]
    async fn a_reserved_host_name_is_not_a_server() {
        let deny = EgressPolicy::new(
            PrivateAddresses::Deny,
            Vec::new(),
            ProviderEndpoints::from_env(|_| None),
        );
        let scope = Arc::new(deny).scope(Vec::<String>::new());
        let node = endpoint("http://metadata.google.internal").unwrap().0;
        let refused = open(&node, None, &scope).await.err();
        assert!(
            matches!(
                refused,
                Some(PubsubError::Egress(EgressRefusal::PrivateAddress))
            ),
            "{refused:?}"
        );
    }
}
