// SPDX-License-Identifier: Apache-2.0
//! The connections to a server, a master behind sentinels, or a cluster.
//!
//! Every command names one key, so a cluster needs no slot table: the client follows the redirect a node answers and
//! remembers the node per key. Each address is checked against the egress policy after it was resolved, also one that a
//! sentinel or a node named.

use std::collections::BTreeMap;
use std::hash::{BuildHasher as _, Hasher as _, RandomState};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::secret::SecretString;
use krishiv_store::egress::{EgressRefusal, EgressScope};
use redis::aio::MultiplexedConnection;
use redis::io::AsyncDNSResolver;
use redis::{
    AsyncConnectionConfig, ClientTlsConfig, Cmd, ConnectionAddr, IntoConnectionInfo as _, Pipeline,
    RedisConnectionInfo, RedisError, RedisFuture, TlsCertificates, Value,
};
use tokio::sync::Mutex;

use crate::error::RedisFailure;
use crate::reply;

/// How often a command is sent on to another node before the client gives up.
const MAX_REDIRECTS: usize = 5;
/// How many attempts a command that only reads gets.
const READ_ATTEMPTS: u32 = 10;
/// How many keys the client remembers the node of. Past it, it forgets them all and learns them again.
const MAX_ROUTES: usize = 10_000;
/// How many connections the client keeps. Past it, it closes them all and connects again as needed.
const MAX_CONNECTIONS: usize = 1024;
const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

/// A host and a port.
pub(crate) type Node = (String, u16);

/// A user name and a password; without a password nothing is sent.
#[derive(Debug, Clone, Default)]
pub(crate) struct Login {
    pub(crate) username: Option<String>,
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

/// Where the server is and how to talk to it.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    /// The servers, or the sentinels when `sentinel_master` is set. They are tried in turn.
    pub(crate) servers: Vec<Node>,
    /// The name under which the sentinels know the master.
    pub(crate) sentinel_master: Option<String>,
    pub(crate) sentinel_login: Login,
    pub(crate) login: Login,
    /// None for plain text.
    pub(crate) tls: Option<Tls>,
    pub(crate) database: i64,
    /// The limit of connecting and of one request.
    pub(crate) timeout: Duration,
}

/// A client. Clones share the connections.
#[derive(Clone)]
pub(crate) struct RedisClient {
    inner: Arc<Inner>,
}

struct Inner {
    settings: Settings,
    scope: EgressScope,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// By node; `None` is the server that the settings lead to.
    connections: BTreeMap<Option<Node>, Connection>,
    /// The node that a cluster said has the key.
    routes: BTreeMap<Vec<u8>, Node>,
    /// The number of the next connection.
    next: u64,
}

#[derive(Clone)]
struct Connection {
    /// Tells a connection from the one that replaced it.
    number: u64,
    connection: MultiplexedConnection,
}

impl std::fmt::Debug for RedisClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisClient").finish_non_exhaustive()
    }
}

/// Where a node sends a command.
enum Redirect {
    /// The key lives there from now on.
    Moved(Node),
    /// This one command goes there, while the key moves.
    Ask(Node),
}

impl RedisClient {
    /// A client that connects on the first command.
    pub(crate) fn new(settings: Settings, scope: EgressScope) -> Self {
        Self {
            inner: Arc::new(Inner {
                settings,
                scope,
                state: Mutex::default(),
            }),
        }
    }

    /// Runs a command that only reads, again after a failure that can pass.
    pub(crate) async fn read(&self, key: &str, command: &Cmd) -> Result<Value, RedisFailure> {
        self.retrying(key, std::slice::from_ref(command), false)
            .await?
            .pop()
            .ok_or(RedisFailure::Protocol("a reply is missing"))
    }

    /// Runs commands that only read in one transaction, so that no write of another client comes between them. Returns
    /// their replies; an error of any of them is the failure of all.
    pub(crate) async fn read_together(
        &self,
        key: &str,
        commands: &[Cmd],
    ) -> Result<Vec<Value>, RedisFailure> {
        let mut wrapped = vec![redis::cmd("MULTI")];
        wrapped.extend_from_slice(commands);
        wrapped.push(redis::cmd("EXEC"));
        match self.retrying(key, &wrapped, true).await?.pop() {
            Some(Value::Array(replies)) if replies.len() == commands.len() => Ok(replies),
            _ => Err(RedisFailure::Protocol("a reply is missing")),
        }
    }

    async fn retrying(
        &self,
        key: &str,
        commands: &[Cmd],
        together: bool,
    ) -> Result<Vec<Value>, RedisFailure> {
        let mut attempt = 1;
        loop {
            match self.in_order(key, commands, together).await {
                Ok(replies) => return Ok(replies),
                Err((_, e)) if e.is_transient() && attempt < READ_ATTEMPTS => {
                    tracing::debug!(attempt, detail = e.log_detail(), "Redis: {e}; trying again");
                    tokio::time::sleep(pause(attempt)).await;
                    attempt += 1;
                }
                Err((_, e)) => return Err(e),
            }
        }
    }

    /// Sends commands for one key in order, once. A failure comes with how many commands from the first on the server
    /// took; it may have taken later ones too.
    pub(crate) async fn write(
        &self,
        key: &str,
        commands: &[Cmd],
    ) -> Result<Vec<Value>, (usize, RedisFailure)> {
        self.in_order(key, commands, false).await
    }

    /// [`Self::write`]; with `together` the commands are one transaction, which a redirect sends again as a whole.
    async fn in_order(
        &self,
        key: &str,
        commands: &[Cmd],
        together: bool,
    ) -> Result<Vec<Value>, (usize, RedisFailure)> {
        let mut replies = Vec::with_capacity(commands.len());
        let mut ask = None;
        for _ in 0..=MAX_REDIRECTS {
            if together {
                replies.clear();
            }
            let rest = commands.get(replies.len()..).unwrap_or_default();
            let (sent, answered) = self
                .send(key, ask.take(), rest, together)
                .await
                .map_err(|e| (replies.len(), e))?;
            let mut stopped = None;
            for value in answered {
                match value.extract_error() {
                    Ok(value) => replies.push(value),
                    Err(e) => {
                        stopped = Some(e);
                        break;
                    }
                }
            }
            let Some(error) = stopped else {
                return if replies.len() == commands.len() {
                    Ok(replies)
                } else {
                    Err((replies.len(), RedisFailure::Protocol("a reply is missing")))
                };
            };
            match redirect(&error, sent.0.clone(), self) {
                Some(Redirect::Moved(node)) => {
                    let mut state = self.inner.state.lock().await;
                    if state.routes.len() >= MAX_ROUTES {
                        state.routes.clear();
                    }
                    state.routes.insert(key.as_bytes().to_vec(), node);
                }
                Some(Redirect::Ask(node)) => ask = Some(node),
                None => {
                    let failure = RedisFailure::of(&error);
                    if failure.needs_reconnect() {
                        // The connection that answered, which after an `ASK` is not the key's.
                        self.forget(key, Some(sent)).await;
                    }
                    return Err((replies.len(), failure));
                }
            }
        }
        self.forget(key, None).await;
        Err((replies.len(), RedisFailure::Redirects))
    }

    /// Sends the commands to the key's node, or to `ask` with the word that makes a node take a key that is on its way.
    async fn send(
        &self,
        key: &str,
        ask: Option<Node>,
        commands: &[Cmd],
        together: bool,
    ) -> Result<((Option<Node>, u64), Vec<Value>), RedisFailure> {
        let asking = ask.is_some();
        let (node, mut connection) = self.connection(key, ask).await?;
        let mut pipeline = Pipeline::with_capacity(commands.len() * (1 + usize::from(asking)));
        for (i, command) in commands.iter().enumerate() {
            // One `ASKING` covers a whole transaction.
            if asking && (!together || i == 0) {
                pipeline.add_command(redis::cmd("ASKING"));
            }
            pipeline.add_command(command.clone());
        }
        let count = pipeline.len();
        let sent = (node, connection.number);
        match connection
            .connection
            .send_packed_commands(&pipeline, 0, count)
            .await
        {
            Ok(values) if asking && together => Ok((sent, values.into_iter().skip(1).collect())),
            // Every second reply is that of `ASKING`.
            Ok(values) if asking => Ok((sent, values.into_iter().skip(1).step_by(2).collect())),
            Ok(values) => Ok((sent, values)),
            Err(e) => {
                let failure = RedisFailure::of(&e);
                if failure.needs_reconnect() {
                    self.forget(key, Some(sent)).await;
                }
                Err(failure)
            }
        }
    }

    /// The connection to `node`, or else to the key's node, made when there is none. The lock is held meanwhile, so that
    /// readers that start together share one.
    async fn connection(
        &self,
        key: &str,
        node: Option<Node>,
    ) -> Result<(Option<Node>, Connection), RedisFailure> {
        let mut state = self.inner.state.lock().await;
        let node = node.or_else(|| state.routes.get(key.as_bytes()).cloned());
        if let Some(connection) = state.connections.get(&node) {
            return Ok((node, connection.clone()));
        }
        let made = match &node {
            Some(node) => self.inner.connect(node).await,
            None => self.inner.connect_home().await,
        };
        let connection = match made {
            Ok(connection) => connection,
            Err(e) => {
                // The node may be gone from the cluster; another one knows who has the key now.
                state.routes.remove(key.as_bytes());
                return Err(e);
            }
        };
        let connection = Connection {
            number: state.next,
            connection,
        };
        state.next += 1;
        // Redirects name the nodes; a server that names ever new ones must not fill the memory.
        if state.connections.len() >= MAX_CONNECTIONS {
            state.connections.clear();
        }
        state.connections.insert(node.clone(), connection.clone());
        Ok((node, connection))
    }

    /// Drops the connection that failed (the key's when `failed` is none) and the key's node, unless another caller
    /// already replaced the connection.
    async fn forget(&self, key: &str, failed: Option<(Option<Node>, u64)>) {
        let mut state = self.inner.state.lock().await;
        let route = state.routes.remove(key.as_bytes());
        let (node, number) = match failed {
            Some((node, number)) => (node, Some(number)),
            None => (route, None),
        };
        if state
            .connections
            .get(&node)
            .is_some_and(|c| number.is_none_or(|n| n == c.number))
        {
            state.connections.remove(&node);
        }
    }
}

/// The redirect in a server's answer, if it is one.
fn redirect(error: &RedisError, sent_to: Option<Node>, client: &RedisClient) -> Option<Redirect> {
    // The library gives the address as one text, and the slot next to it.
    let (address, _slot) = error.redirect_node()?;
    let (host, port) = split_address(address)?;
    let host = if host.is_empty() || host == "?" {
        // A node that does not know its own name leaves the host out and means the one that was asked.
        match sent_to {
            Some((host, _)) => host,
            None => client.inner.settings.servers.first()?.0.clone(),
        }
    } else {
        host.to_owned()
    };
    Some(if error.code() == Some("ASK") {
        Redirect::Ask((host, port))
    } else {
        Redirect::Moved((host, port))
    })
}

/// The host and the port of `host:port`; an IPv6 address may stand in brackets.
pub(crate) fn split_address(address: &str) -> Option<(&str, u16)> {
    let (host, port) = address.rsplit_once(':')?;
    // A cluster names an IPv6 node without brackets.
    let host = match host.strip_prefix('[') {
        Some(bracketed) => bracketed.strip_suffix(']')?,
        None if host.ends_with(']') => return None,
        None => host,
    };
    Some((host, port.parse().ok().filter(|port| *port != 0)?))
}

impl Inner {
    /// Connects to the server or, with sentinels, to the master they name.
    async fn connect_home(&self) -> Result<MultiplexedConnection, RedisFailure> {
        let mut last = RedisFailure::Client {
            reason: "there is no server to connect to",
            detail: String::new(),
        };
        for server in &self.settings.servers {
            let made = match &self.settings.sentinel_master {
                None => self.connect(server).await,
                Some(name) => match self.master(server, name).await {
                    Ok(master) => self.connect(&master).await,
                    Err(e) => Err(e),
                },
            };
            match made {
                Ok(connection) => return Ok(connection),
                Err(e) => {
                    tracing::debug!(
                        detail = e.log_detail(),
                        "Redis: a server cannot be used: {e}"
                    );
                    // A failure that can pass says more about what to do than one of a server that is misconfigured.
                    if !last.is_transient() {
                        last = e;
                    }
                }
            }
        }
        Err(last)
    }

    /// The master's address, as one sentinel knows it.
    async fn master(&self, sentinel: &Node, name: &str) -> Result<Node, RedisFailure> {
        let mut connection = self
            .open(sentinel, &self.settings.sentinel_login, 0)
            .await?;
        let mut command = redis::cmd("SENTINEL");
        command.arg("get-master-addr-by-name").arg(name);
        let reply = connection
            .send_packed_command(&command)
            .await
            .and_then(Value::extract_error)
            .map_err(|e| RedisFailure::of(&e))?;
        match reply {
            Value::Nil => Err(RedisFailure::Client {
                reason: "the sentinel does not know a master of this name",
                detail: String::new(),
            }),
            Value::Array(parts) => match parts.as_slice() {
                [host, port] => reply::text(host)
                    .filter(|host| !host.is_empty())
                    .map(str::to_owned)
                    .zip(reply::text(port).and_then(|p| p.parse().ok().filter(|p| *p != 0))),
                _ => None,
            }
            .ok_or(RedisFailure::Protocol("the master's address is not valid")),
            _ => Err(RedisFailure::Protocol("the master's address is not valid")),
        }
    }

    async fn connect(&self, node: &Node) -> Result<MultiplexedConnection, RedisFailure> {
        self.open(node, &self.settings.login, self.settings.database)
            .await
    }

    async fn open(
        &self,
        (host, port): &Node,
        login: &Login,
        database: i64,
    ) -> Result<MultiplexedConnection, RedisFailure> {
        let unusable = |e: &RedisError| RedisFailure::Client {
            reason: "the TLS settings or the certificates cannot be used",
            detail: e.to_string(),
        };
        let mut settings = RedisConnectionInfo::default()
            .set_db(database)
            .set_skip_set_lib_name();
        if let Some(password) = &login.password {
            settings = settings.set_password(password.expose_secret());
            if let Some(username) = &login.username {
                settings = settings.set_username(username);
            }
        }
        let address = match self.settings.tls {
            None => ConnectionAddr::Tcp(host.clone(), *port),
            Some(_) => ConnectionAddr::TcpTls {
                host: host.clone(),
                port: *port,
                insecure: false,
                tls_params: None,
            },
        };
        let info = address
            .into_connection_info()
            .map_err(|e| unusable(&e))?
            .set_redis_settings(settings);
        let client = match &self.settings.tls {
            None => redis::Client::open(info),
            Some(tls) => {
                // The client library takes the process's provider and would panic without one. An error means that there
                // is one already.
                if rustls::crypto::CryptoProvider::get_default().is_none() {
                    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
                }
                let certificates = TlsCertificates {
                    client_tls: tls
                        .identity
                        .as_ref()
                        .map(|(certificate, key)| ClientTlsConfig {
                            client_cert: certificate.as_bytes().to_vec(),
                            client_key: key.expose_secret().as_bytes().to_vec(),
                        }),
                    root_cert: tls.ca.as_ref().map(|ca| ca.as_bytes().to_vec()),
                };
                redis::Client::build_with_tls(info, certificates)
            }
        }
        .map_err(|e| unusable(&e))?;
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(self.settings.timeout))
            .set_response_timeout(Some(self.settings.timeout))
            .set_dns_resolver(Resolver(self.scope.clone()));
        Box::pin(client.get_multiplexed_async_connection_with_config(&config))
            .await
            .map_err(|e| RedisFailure::of(&e))
    }
}

/// Resolves a host and keeps the addresses that the egress policy allows.
struct Resolver(EgressScope);

/// A refusal as the source of the resolver's error. The client library hides the error it is given, and only that
/// error's source can still be reached, so [`EgressRefusal::find_in`] finds the refusal there.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Refused(#[source] EgressRefusal);

fn refused(refusal: EgressRefusal) -> std::io::Error {
    std::io::Error::other(Refused(refusal))
}

impl AsyncDNSResolver for Resolver {
    fn resolve<'a, 'b: 'a>(
        &'a self,
        host: &'b str,
        port: u16,
    ) -> RedisFuture<'a, Box<dyn Iterator<Item = SocketAddr> + Send + 'a>> {
        Box::pin(async move {
            // A credential provider's name is pinned to the metadata address: never a server.
            self.0.check_redirect(host).map_err(refused)?;
            let found: Vec<IpAddr> = tokio::net::lookup_host((host, port))
                .await?
                .map(|address| address.ip())
                .collect();
            let allowed = self.0.filter(host, &found).map_err(refused)?;
            let addresses = allowed.into_iter().map(move |ip| SocketAddr::new(ip, port));
            Ok(Box::new(addresses) as Box<dyn Iterator<Item = SocketAddr> + Send + 'a>)
        })
    }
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
