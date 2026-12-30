// SPDX-License-Identifier: Apache-2.0
//! The connection to a server of the cluster.
//!
//! The client library may repair a connection once, to the same addresses. After that, and after every failure of the
//! network, the connection is dropped here and a new one is made, which resolves the host, asks the egress policy and
//! reads the login again.

use std::hash::{BuildHasher as _, Hasher as _, RandomState};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use async_nats::connection::State as Connected;
use async_nats::jetstream::context::{Context, ContextBuilder};
use async_nats::{Client, ConnectOptions};
use krishiv_common::secret::SecretString;
use krishiv_store::egress::EgressScope;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore};
use tokio::sync::Mutex;

use crate::error::NatsFailure;

/// How many attempts a request that only reads gets.
const READ_ATTEMPTS: u32 = 10;
const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

/// A host and a port.
pub(crate) type Node = (String, u16);

/// What the client logs in with.
#[derive(Debug, Clone)]
pub(crate) enum Login {
    Nobody,
    User {
        username: String,
        password: SecretString,
    },
    Token(SecretString),
}

/// Certificates as PEM text.
#[derive(Debug, Clone, Default)]
pub(crate) struct Tls {
    /// The authorities to trust in place of the system's.
    pub(crate) ca: Option<String>,
    /// The client's certificate and its key.
    pub(crate) identity: Option<(String, SecretString)>,
}

/// Where the servers are and how to talk to them.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    /// Servers of one cluster. They are tried in turn.
    pub(crate) servers: Vec<Node>,
    pub(crate) login: Login,
    /// None for plain text.
    pub(crate) tls: Option<Tls>,
    /// The JetStream domain, if it is not the server's own.
    pub(crate) domain: Option<String>,
    /// The limit of connecting and of one request.
    pub(crate) timeout: Duration,
}

/// A client. Clones share the connection.
#[derive(Clone)]
pub(crate) struct NatsClient {
    inner: Arc<Inner>,
}

struct Inner {
    settings: Settings,
    scope: EgressScope,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    session: Option<Session>,
    /// The number of the next connection.
    next: u64,
}

/// One connection.
#[derive(Clone)]
pub(crate) struct Session {
    /// Tells a connection from the one that replaced it.
    number: u64,
    pub(crate) client: Client,
    pub(crate) jetstream: Context,
}

impl std::fmt::Debug for NatsClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsClient").finish_non_exhaustive()
    }
}

impl NatsClient {
    /// A client that connects on the first request.
    pub(crate) fn new(settings: Settings, scope: EgressScope) -> Self {
        Self {
            inner: Arc::new(Inner {
                settings,
                scope,
                state: Mutex::default(),
            }),
        }
    }

    /// Makes a request that only reads, again after a failure that can pass.
    pub(crate) async fn read<T, F>(&self, request: impl Fn(Session) -> F) -> Result<T, NatsFailure>
    where
        F: Future<Output = Result<T, NatsFailure>>,
    {
        let mut attempt = 1;
        loop {
            let failure = match self.session().await {
                Ok(session) => match request(session.clone()).await {
                    Ok(answer) => return Ok(answer),
                    Err(e) => {
                        self.failed(&session, &e).await;
                        e
                    }
                },
                Err(e) => e,
            };
            if !failure.is_transient() || attempt >= READ_ATTEMPTS {
                return Err(failure);
            }
            tracing::debug!(
                attempt,
                detail = failure.log_detail(),
                "NATS: {failure}; trying again"
            );
            tokio::time::sleep(pause(attempt)).await;
            attempt += 1;
        }
    }

    /// The connection, made now if there is none that works. The lock is held meanwhile, so the readers of a source
    /// share one.
    pub(crate) async fn session(&self) -> Result<Session, NatsFailure> {
        let mut state = self.inner.state.lock().await;
        if let Some(session) = &state.session
            && session.client.connection_state() == Connected::Connected
        {
            return Ok(session.clone());
        }
        state.session = None;
        let client = Box::pin(self.inner.connect()).await?;
        let session = Session {
            number: state.next,
            jetstream: self.inner.jetstream(client.clone()),
            client,
        };
        state.next += 1;
        state.session = Some(session.clone());
        Ok(session)
    }

    /// Drops the connection after a failure that asks for a new one, unless it was already replaced.
    pub(crate) async fn failed(&self, session: &Session, failure: &NatsFailure) {
        if !failure.needs_reconnect() {
            return;
        }
        let mut state = self.inner.state.lock().await;
        if state
            .session
            .as_ref()
            .is_some_and(|s| s.number == session.number)
        {
            state.session = None;
        }
    }
}

impl Inner {
    fn jetstream(&self, client: Client) -> Context {
        let timeout = self.settings.timeout;
        let builder = ContextBuilder::new().timeout(timeout).ack_timeout(timeout);
        match &self.settings.domain {
            Some(domain) => builder.domain(domain).build(client),
            None => builder.build(client),
        }
    }

    /// Connects to the first server that answers.
    async fn connect(&self) -> Result<Client, NatsFailure> {
        let mut last = NatsFailure::Client {
            reason: "there is no server to connect to",
            detail: String::new(),
        };
        for node in &self.settings.servers {
            match self.open(node).await {
                Ok(client) => return Ok(client),
                // A failure that can pass is worth another attempt, whatever the other servers said.
                Err(e) if !last.is_transient() => last = e,
                Err(_) => {}
            }
        }
        Err(last)
    }

    async fn open(&self, (host, port): &Node) -> Result<Client, NatsFailure> {
        // A credential provider's name is pinned to the metadata address: never a server.
        self.scope
            .check_redirect(host)
            .map_err(NatsFailure::Egress)?;
        let timeout = self.settings.timeout;
        let lookup = tokio::time::timeout(timeout, tokio::net::lookup_host((host.as_str(), *port)));
        let found: Vec<IpAddr> = lookup
            .await
            .map_err(|_| NatsFailure::Timeout)?
            .map_err(|e| NatsFailure::Transport {
                detail: e.to_string(),
            })?
            .map(|address| address.ip())
            .collect();
        let allowed = self
            .scope
            .filter(host, &found)
            .map_err(NatsFailure::Egress)?;
        let scheme = match self.settings.tls {
            Some(_) => "tls",
            None => "nats",
        };
        // The addresses that were checked, not the name: the library would resolve it again.
        let addresses: Vec<String> = allowed
            .into_iter()
            .map(|ip| format!("{scheme}://{}", SocketAddr::new(ip, *port)))
            .collect();
        let mut options = self
            .login()
            .name("krishiv")
            .connection_timeout(timeout)
            .request_timeout(Some(timeout))
            // Servers that the server names were not checked against the egress policy.
            .ignore_discovered_servers()
            .max_reconnects(1);
        if let Some(tls) = &self.settings.tls {
            options = options
                .require_tls(true)
                .tls_client_config(tls.config()?)
                .tls_server_name(host);
        }
        options
            .connect(addresses)
            .await
            .map_err(|e| NatsFailure::of(&e))
    }

    fn login(&self) -> ConnectOptions {
        let options = ConnectOptions::new();
        let secret = |s: &SecretString| s.expose_secret().to_owned();
        match &self.settings.login {
            Login::Nobody => options,
            Login::User { username, password } => {
                options.user_and_password(username.clone(), secret(password))
            }
            Login::Token(token) => options.token(secret(token)),
        }
    }
}

impl Tls {
    fn config(&self) -> Result<ClientConfig, NatsFailure> {
        fn unusable(e: impl std::fmt::Display) -> NatsFailure {
            NatsFailure::Client {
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
