// SPDX-License-Identifier: Apache-2.0
//! A session of MySQL over `mysql_async`, for the write path.
//!
//! The driver dials by itself, so the caller resolves the host and gives only addresses its rule
//! allows. A statement is timed here, for the server's own limit covers only `SELECT`: a session
//! whose statement ran out of time is killed on the server and never used again.

use std::any::Any;
use std::fmt;
use std::future::Future;
use std::net::IpAddr;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use mysql_async::prelude::Queryable as _;
use mysql_async::{
    Conn, DriverError, Error, IoError, Opts, OptsBuilder, Params, SslOpts, Statement, Value,
};

use super::url::{SslMode, Target};
use crate::write::encode::Parameter;
use crate::write::options::Isolation;
use crate::write::session::{CommitError, ServerError, Session};
use crate::write::transaction::{Insert, MAX_INSERT_BYTES, Settings};

/// How long dialling, TLS and the sign-in may take together when the URL sets no `connectTimeout`.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a goodbye to the server may take. The server ends the session without it too.
const GOODBYE: Duration = Duration::from_secs(1);
/// How long the request that ends a session on the server may take.
const KILL: Duration = Duration::from_secs(5);
/// The statements the driver keeps prepared. A write uses two: a full batch and the last one.
const STATEMENTS: usize = 4;

/// Asks the server, over a connection of its own, to end one session and what it runs.
pub type Kill = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// Why no session was opened. The text holds no password.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    /// No address was given.
    #[error("the host has no address that may be dialled")]
    NoAddress,
    /// The time ran out.
    #[error("no session within {} s", .0.as_secs_f32())]
    TimedOut(Duration),
    /// The URL asks for TLS and the server has none.
    #[error("the server does not offer TLS, which sslMode asks for")]
    NoTls,
    /// The network, TLS or the server refused.
    #[error("{0}")]
    Failed(#[source] ServerError),
}

/// Opens a session at the first of `addresses` that answers. The caller has checked each of them.
///
/// `roots` are more certificates to trust, in PEM; `max_message` bounds each message of the server.
///
/// # Errors
///
/// [`ConnectError`].
pub async fn connect(
    target: &Target,
    addresses: &[IpAddr],
    roots: &[u8],
    max_message: usize,
) -> Result<MySqlSession, ConnectError> {
    // The driver takes the process's provider and panics without one. An error means there is one.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let limit = target.connect_timeout.unwrap_or(CONNECT_TIMEOUT);
    let end = tokio::time::Instant::now() + limit;
    let mut last = ConnectError::NoAddress;
    for (i, address) in addresses.iter().enumerate() {
        // An address that never answers leaves time for the others.
        let left = end.saturating_duration_since(tokio::time::Instant::now());
        let share = left / u32::try_from(addresses.len() - i).unwrap_or(u32::MAX);
        let opts = options(target, *address, roots, max_message);
        let open = guarded(MySqlSession::open(opts, target, max_message));
        last = match tokio::time::timeout(share, open).await {
            Err(_) => ConnectError::TimedOut(limit),
            Ok(Ok(session)) => return Ok(session),
            Ok(Err(Error::Driver(DriverError::NoClientSslFlagFromServer))) => {
                return Err(ConnectError::NoTls);
            }
            // The server answered: another address would say the same.
            Ok(Err(error @ Error::Server(_))) => return Err(ConnectError::Failed(failed(error))),
            Ok(Err(error)) => ConnectError::Failed(failed(error)),
        };
    }
    Err(last)
}

fn options(target: &Target, address: IpAddr, roots: &[u8], max_message: usize) -> Opts {
    OptsBuilder::default()
        // The name is what TLS checks; the address is the only thing dialled.
        .ip_or_hostname(target.host.clone())
        .resolved_ips(Some(vec![address]))
        .tcp_port(target.port)
        // The driver would go on over a Unix socket the server names, past the address rule.
        .prefer_socket(false)
        .user(Some(target.user.clone()))
        .pass(target.password.clone())
        .db_name(target.database.clone())
        .ssl_opts(tls(target.ssl_mode, roots))
        .enable_cleartext_plugin(false)
        .secure_auth(true)
        // Connector/J counts the rows an update finds, not those it changes.
        .client_found_rows(true)
        .max_allowed_packet(Some(max_message))
        .stmt_cache_size(STATEMENTS)
        .into()
}

fn tls(mode: SslMode, roots: &[u8]) -> Option<SslOpts> {
    let opts = SslOpts::default();
    let opts = match mode {
        SslMode::Disabled => return None,
        SslMode::Unchecked => opts
            .with_danger_accept_invalid_certs(true)
            .with_danger_skip_domain_validation(true),
        SslMode::VerifyCa => opts.with_danger_skip_domain_validation(true),
        SslMode::VerifyIdentity => opts,
    };
    Some(if roots.is_empty() {
        opts
    } else {
        opts.with_root_certs(vec![roots.to_vec().into()])
    })
}

/// Runs the driver's `work`; a panic in it is an error of this session only.
async fn guarded<T>(work: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .unwrap_or_else(|_| Err(Error::Other("the MySQL driver panicked".into())))
}

/// The error without what could hold a row or a password: some of the driver's errors carry values.
fn failed(error: Error) -> ServerError {
    match error {
        Error::Server(server) => ServerError::new(
            server.message.clone(),
            Some(server.state.clone()),
            Some(u32::from(server.code)),
            server,
        ),
        Error::Io(IoError::Io(io)) => ServerError::new(io.to_string(), None, None, io),
        Error::Io(tls) => {
            let text = tls.to_string();
            ServerError::new(text.clone(), None, None, text)
        }
        other => {
            let text = match &other {
                Error::Driver(DriverError::ConnectionClosed) => "the server closed the connection",
                Error::Driver(DriverError::PacketTooLarge) => {
                    "a message is larger than the connection allows"
                }
                Error::Driver(DriverError::CleartextPluginDisabled) => {
                    "the server asks for the password in clear text, which is refused"
                }
                Error::Driver(DriverError::MysqlOldPasswordDisabled) => {
                    "the server asks for the password in its format before 4.1, which is refused"
                }
                Error::Driver(DriverError::UnknownAuthPlugin { .. }) => {
                    "the server asks for a sign-in method that is not supported"
                }
                Error::Other(_) => "the MySQL driver stopped unexpectedly",
                _ => "the MySQL driver could not read the server's answer",
            };
            ServerError::new(text.to_owned(), None, None, text)
        }
    }
}

/// Whether an error of `COMMIT` says that no row was kept.
///
/// Class 40 is a rollback, and 3101 is group replication's. Others, such as 1180 ("got error during
/// COMMIT") or a server shutting down, can come after the commit was recorded.
fn rolled_back(error: &ServerError) -> bool {
    error.number() == Some(3101)
        || error
            .state()
            .is_some_and(|state| state.starts_with("40") && state != "40003")
}

/// One value as the driver sends it, or the error Connector/J gives.
fn value(parameter: &Parameter<'_>) -> Result<Value, ServerError> {
    // As text: the server reads a binary `float` as a `double`, and 0.1 would arrive as
    // 0.10000000149011612.
    let number = |finite: bool, text: String| {
        if finite {
            return Ok(Value::Bytes(text.into_bytes()));
        }
        let text = format!("'{text}' is not a valid numeric or approximate numeric value");
        Err(ServerError::new(
            text.clone(),
            Some("S1009".to_owned()),
            None,
            text,
        ))
    };
    Ok(match parameter {
        Parameter::Null => Value::NULL,
        Parameter::Boolean(v) => Value::Int(i64::from(*v)),
        Parameter::Int(v) => Value::Int(i64::from(*v)),
        Parameter::Long(v) => Value::Int(*v),
        Parameter::Float(v) => number(v.is_finite(), format!("{v:?}"))?,
        Parameter::Double(v) => number(v.is_finite(), format!("{v:?}"))?,
        Parameter::Str(v) => Value::Bytes(v.as_bytes().to_vec()),
        Parameter::Bytes(v) => Value::Bytes(v.to_vec()),
        Parameter::Text(v) => Value::Bytes(v.clone().into_bytes()),
    })
}

/// The `sql_mode` that makes the server refuse a value a column cannot hold, when it is not set.
fn strict_mode(current: &str) -> Option<String> {
    let strict = current
        .split(',')
        .any(|mode| mode.eq_ignore_ascii_case("STRICT_TRANS_TABLES"));
    match (strict, current) {
        (true, _) => None,
        (false, "") => Some("STRICT_TRANS_TABLES".to_owned()),
        (false, modes) => Some(format!("{modes},STRICT_TRANS_TABLES")),
    }
}

/// The level of the next transaction, or nothing when each insert commits by itself.
const fn isolation_text(isolation: Isolation) -> Option<&'static str> {
    match isolation {
        Isolation::None => None,
        Isolation::ReadUncommitted => Some("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"),
        Isolation::ReadCommitted => Some("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"),
        Isolation::RepeatableRead => Some("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"),
        Isolation::Serializable => Some("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
    }
}

/// The shorter of two limits.
fn shorter(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// A signed-in session. Dropping it closes the connection, which rolls an open transaction back.
pub struct MySqlSession {
    /// Gone once an answer was not read to its end: the next one could not be told from it.
    conn: Option<Conn>,
    kill: Kill,
    /// The limit of each statement but `COMMIT` and `ROLLBACK`.
    limit: Option<Duration>,
    /// The longest wait for any answer.
    socket: Option<Duration>,
    /// The insert prepared last, with its number of rows.
    insert: Option<(usize, Statement)>,
    in_transaction: bool,
    max_bytes: usize,
    held: Option<Box<dyn Any + Send>>,
}

impl fmt::Debug for MySqlSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The driver's options hold the password.
        f.debug_struct("MySqlSession")
            .field("open", &self.conn.is_some())
            .field("in_transaction", &self.in_transaction)
            .finish_non_exhaustive()
    }
}

impl MySqlSession {
    async fn open(opts: Opts, target: &Target, max_message: usize) -> Result<Self, Error> {
        let mut conn = Conn::new(opts.clone()).await?;
        let (mode, packet): (String, u64) = conn
            .query_first("SELECT @@session.sql_mode, @@session.max_allowed_packet")
            .await?
            .ok_or(Error::Driver(DriverError::ConnectionClosed))?;
        if let Some(mode) = target.strict.then(|| strict_mode(&mode)).flatten() {
            // The name of a mode has no quote.
            conn.query_drop(format!("SET SESSION sql_mode = '{mode}'"))
                .await?;
        }
        let id = conn.id();
        Ok(Self {
            conn: Some(conn),
            kill: Arc::new(move || kill(opts.clone(), id).boxed()),
            limit: None,
            socket: target.socket_timeout,
            insert: None,
            in_transaction: false,
            held: None,
            // Half of the smaller limit leaves room for the lengths and types beside the values.
            max_bytes: usize::try_from(packet / 2)
                .unwrap_or(usize::MAX)
                .min(max_message / 2)
                .clamp(1, MAX_INSERT_BYTES),
        })
    }

    /// Keeps `memory` until the session ends.
    #[must_use]
    pub fn holding(mut self, memory: impl Any + Send) -> Self {
        self.held = Some(Box::new(memory));
        self
    }

    /// What ends this session on the server from another task.
    #[must_use]
    pub fn killer(&self) -> Kill {
        Arc::clone(&self.kill)
    }

    /// Runs `work` on the connection within `limit`. The connection is taken out meanwhile, so it
    /// closes when the time runs out, when the caller stops waiting, and after any error that is not
    /// an answer of the server.
    async fn on<T>(
        &mut self,
        limit: Option<Duration>,
        work: impl AsyncFnOnce(&mut Conn) -> Result<T, Error>,
    ) -> Result<T, ServerError> {
        let Some(mut conn) = self.conn.take() else {
            let text = "the connection is closed";
            return Err(ServerError::new(text.to_owned(), None, None, text));
        };
        let done = {
            let work = guarded(work(&mut conn));
            match limit {
                Some(limit) => tokio::time::timeout(limit, work).await,
                None => Ok(work.await),
            }
        };
        match done {
            Ok(Ok(value)) => {
                self.conn = Some(conn);
                Ok(value)
            }
            Ok(Err(error)) => {
                if matches!(error, Error::Server(_)) && !error.is_fatal() {
                    self.conn = Some(conn);
                }
                Err(failed(error))
            }
            Err(_) => {
                // The server goes on with the statement when only the socket closes.
                drop(conn);
                (self.kill)().await;
                let text = "the statement ran longer than its time limit and was cancelled";
                Err(ServerError::new(text.to_owned(), None, None, text))
            }
        }
    }

    fn statement_limit(&self) -> Option<Duration> {
        shorter(self.limit, self.socket)
    }
}

/// Ends session `id` on the server. Nothing depends on it, so its failure is not told.
async fn kill(opts: Opts, id: u32) {
    let work = guarded(async move {
        let mut conn = Conn::new(opts).await?;
        conn.query_drop(format!("KILL {id}")).await?;
        conn.disconnect().await
    });
    let _ = tokio::time::timeout(KILL, work).await;
}

impl Session for MySqlSession {
    fn begin<'a>(
        &'a mut self,
        _insert: &'a Insert,
        settings: Settings<'a>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            // The zone stays the server's, as with Connector/J: dates and times are sent as text.
            self.limit = settings.timeout;
            self.insert = None;
            if let Some(level) = isolation_text(settings.isolation) {
                self.on(self.statement_limit(), async |conn| {
                    conn.query_drop(level).await?;
                    conn.query_drop("START TRANSACTION").await
                })
                .await?;
                self.in_transaction = true;
            } else {
                // A server may start its sessions without autocommit, and no COMMIT follows here.
                self.on(self.statement_limit(), async |conn| {
                    conn.query_drop("SET autocommit = 1").await
                })
                .await?;
            }
            Ok(())
        })
    }

    fn insert<'a>(
        &'a mut self,
        insert: &'a Insert,
        values: &'a [Parameter<'a>],
        rows: usize,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let values = values.iter().map(value).collect::<Result<Vec<_>, _>>()?;
            let limit = self.statement_limit();
            let statement = match &self.insert {
                Some((prepared, statement)) if *prepared == rows => statement.clone(),
                _ => {
                    let text = insert
                        .dialect
                        .insert_text(&insert.table, &insert.names, rows);
                    let statement = self.on(limit, async |conn| conn.prep(text).await).await?;
                    self.insert = Some((rows, statement.clone()));
                    statement
                }
            };
            self.on(limit, async |conn| {
                conn.exec_drop(statement, Params::Positional(values)).await
            })
            .await
        })
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        Box::pin(async move {
            if !std::mem::take(&mut self.in_transaction) {
                return Ok(());
            }
            // Killing a commit that takes long would only make its result unknown.
            self.on(self.socket, async |conn| conn.query_drop("COMMIT").await)
                .await
                .map_err(|error| {
                    if rolled_back(&error) {
                        CommitError::RolledBack(error)
                    } else {
                        CommitError::Unknown(error)
                    }
                })
        })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>> {
        Box::pin(async move {
            if !std::mem::take(&mut self.in_transaction) {
                return Ok(());
            }
            self.on(self.socket, async |conn| conn.query_drop("ROLLBACK").await)
                .await
        })
    }

    fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            if let Some(conn) = self.conn {
                let _ = tokio::time::timeout(GOODBYE, guarded(conn.disconnect())).await;
            }
        })
    }

    fn limit(&mut self, seconds: u64) -> BoxFuture<'_, Result<(), ServerError>> {
        self.limit = (seconds > 0).then(|| Duration::from_secs(seconds));
        Box::pin(async { Ok(()) })
    }

    fn run<'a>(&'a mut self, text: &'a str) -> BoxFuture<'a, Result<(), ServerError>> {
        // The driver lets a plain query hold several statements; a prepared one holds one.
        Box::pin(self.on(self.statement_limit(), async move |conn| {
            let statement = conn.prep(text).await?;
            conn.exec_drop(&statement, Params::Empty).await?;
            conn.close(statement).await
        }))
    }

    fn columns<'a>(&'a mut self, text: &'a str) -> BoxFuture<'a, Result<Vec<String>, ServerError>> {
        Box::pin(self.on(self.statement_limit(), async move |conn| {
            let statement = conn.prep(text).await?;
            let names = statement
                .columns()
                .iter()
                .map(|column| column.name_str().into_owned())
                .collect();
            conn.close(statement).await?;
            Ok(names)
        }))
    }

    fn max_bytes(&self) -> usize {
        self.max_bytes
    }
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
