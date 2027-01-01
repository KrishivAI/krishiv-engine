// SPDX-License-Identifier: Apache-2.0
//! A session of SQL Server over `tiberius`, for the write path.
//!
//! The driver gets a socket that is already open, so the address rule is asked right before each
//! dial. A statement is timed here; one that runs out of time loses its connection, on which the
//! server ends the statement and rolls the transaction back.

use std::any::Any;
use std::fmt;
use std::future::Future;
use std::net::IpAddr;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{FutureExt as _, TryStreamExt as _};
use tiberius::error::Error;
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, IsolationLevel, Query, QueryStream};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt as _};

use super::url::{Encrypt, Target};
use super::value::value;
use crate::dial::{DialError, dial};
use crate::write::encode::Parameter;
use crate::write::options::Isolation;
use crate::write::session::{CommitError, ServerError, Session};
use crate::write::transaction::{Insert, Settings};

/// How long a goodbye to the server may take. The server ends the session without it too.
const GOODBYE: Duration = Duration::from_secs(1);
/// The lowest class of an error after which the server closes the connection.
const FATAL_CLASS: u8 = 20;

type Connection = Client<Compat<TcpStream>>;

/// Why no session was opened. The text holds no password.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    /// The host has no address, or none that may be dialled, or none that answers.
    #[error(transparent)]
    Dial(#[from] DialError),
    /// The time ran out.
    #[error("no session within {} s", .0.as_secs_f32())]
    TimedOut(Duration),
    /// TLS or the server refused.
    #[error("{0}")]
    Failed(#[source] ServerError),
}

/// Opens a session at the first address of the target's host that `allowed` lets through and that
/// answers.
///
/// # Errors
/// [`ConnectError`].
pub async fn connect(
    target: &Target,
    allowed: impl Fn(IpAddr) -> bool,
) -> Result<SqlServerSession, ConnectError> {
    // The driver takes the process's provider. An error means that one is installed.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let work = async {
        let (stream, _) = dial(&target.host, target.port, allowed).await?;
        let _ = stream.set_nodelay(true);
        Box::pin(guarded(Client::connect(
            config(target),
            stream.compat_write(),
        )))
        .await
        .map_err(|error| ConnectError::Failed(failed(error)))
    };
    let client = tokio::time::timeout(target.login_timeout, work)
        .await
        .map_err(|_| ConnectError::TimedOut(target.login_timeout))??;
    Ok(SqlServerSession {
        client: Some(client),
        limit: None,
        socket: target.socket_timeout,
        in_transaction: false,
        held: None,
    })
}

fn config(target: &Target) -> Config {
    let mut config = Config::new();
    config.host(&target.host);
    config.port(target.port);
    if let Some(database) = &target.database {
        config.database(database);
    }
    config.application_name(&target.application);
    config.authentication(AuthMethod::sql_server(&target.user, &target.password));
    config.readonly(target.read_only);
    // This module keeps the time.
    config.handshake_timeout(None);
    config.command_timeout(None);
    match target.encrypt {
        Encrypt::SignIn => {
            config.encryption(EncryptionLevel::Off);
            // As mssql-jdbc: a sign-in that is all that is encrypted does not check the certificate.
            config.trust_cert();
        }
        Encrypt::Unchecked => {
            config.encryption(EncryptionLevel::Required);
            config.trust_cert();
        }
        Encrypt::Verified => {
            config.encryption(EncryptionLevel::Required);
            if let Some(name) = &target.certificate_host {
                config.hostname_in_certificate(name);
            }
        }
    }
    config
}

/// Turns a panic of the driver into an error of this query alone.
async fn guarded<T>(work: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .unwrap_or_else(|_| Err(Error::Protocol("the SQL Server driver panicked".into())))
}

/// The error without the driver's own texts, which speak of its API and may hold a value.
fn failed(error: Error) -> ServerError {
    match error {
        Error::Server(token) => ServerError::new(
            token.message().to_owned(),
            Some(state(token.code(), token.state())),
            Some(token.code()),
            token,
        ),
        Error::Io { message, .. } => ServerError::new(message.clone(), None, None, message),
        other => {
            let text = match other {
                Error::Tls(_) => {
                    "TLS with the server failed; its certificate must be trusted and name the host, \
                     unless trustServerCertificate=true"
                }
                Error::Routing { .. } => {
                    "the server sends the connection to another server, which is not supported"
                }
                _ => "the SQL Server driver could not read the server's answer",
            };
            ServerError::new(text.to_owned(), None, None, text)
        }
    }
}

/// The SQLSTATE mssql-jdbc gives an error of the server (its `generateStateCode`).
fn state(number: u32, state: u8) -> String {
    match number {
        8152 => "22001".to_owned(),
        515 | 547 | 2601 | 2627 => "23000".to_owned(),
        2714 => "S0001".to_owned(),
        208 => "S0002".to_owned(),
        1205 => "40001".to_owned(),
        _ => format!("S{state:04}"),
    }
}

/// Whether the server's answer to a commit says that nothing was kept: a deadlock victim, a
/// transaction that cannot be committed, a conflict under snapshot isolation or between memory tables,
/// or no transaction at all.
fn rolled_back(number: Option<u32>) -> bool {
    matches!(
        number,
        Some(1205 | 3902 | 3930 | 3960 | 3998 | 41301 | 41302 | 41305 | 41325)
    )
}

fn level(isolation: Isolation) -> Option<IsolationLevel> {
    Some(match isolation {
        Isolation::None => return None,
        Isolation::ReadUncommitted => IsolationLevel::ReadUncommitted,
        Isolation::ReadCommitted => IsolationLevel::ReadCommitted,
        Isolation::RepeatableRead => IsolationLevel::RepeatableRead,
        Isolation::Serializable => IsolationLevel::Serializable,
    })
}

fn shorter(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// A signed-in session. Dropping it closes the connection.
pub struct SqlServerSession {
    client: Option<Connection>,
    /// The limit of one statement.
    limit: Option<Duration>,
    /// The URL's `socketTimeout`.
    socket: Option<Duration>,
    in_transaction: bool,
    held: Option<Box<dyn Any + Send>>,
}

impl fmt::Debug for SqlServerSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlServerSession")
            .field("open", &self.client.is_some())
            .field("in_transaction", &self.in_transaction)
            .finish_non_exhaustive()
    }
}

impl SqlServerSession {
    /// Keeps `memory` until the session ends.
    #[must_use]
    pub fn holding(mut self, memory: impl Any + Send) -> Self {
        self.held = Some(Box::new(memory));
        self
    }

    /// Runs `work` on the connection within `limit`. The connection is taken out meanwhile, so it
    /// closes when the time runs out, when the caller stops waiting, and after any error that is not
    /// an answer of the server.
    async fn on<T>(
        &mut self,
        limit: Option<Duration>,
        work: impl AsyncFnOnce(&mut Connection) -> Result<T, Error>,
    ) -> Result<T, ServerError> {
        let Some(mut client) = self.client.take() else {
            let text = "the connection is closed";
            return Err(ServerError::new(text.to_owned(), None, None, text));
        };
        let done = {
            let work = guarded(work(&mut client));
            match limit {
                Some(limit) => tokio::time::timeout(limit, work).await,
                None => Ok(work.await),
            }
        };
        match done {
            Ok(Ok(value)) => {
                self.client = Some(client);
                Ok(value)
            }
            Ok(Err(error)) => {
                if matches!(&error, Error::Server(token) if token.class() < FATAL_CLASS) {
                    self.client = Some(client);
                }
                Err(failed(error))
            }
            Err(_) => {
                let text = "the statement ran longer than its time limit and was cancelled";
                Err(ServerError::new(text.to_owned(), None, None, text))
            }
        }
    }

    fn statement_limit(&self) -> Option<Duration> {
        shorter(self.limit, self.socket)
    }
}

/// Reads every result, which brings the error of a later statement, and keeps no row.
async fn drain(mut answer: QueryStream<'_>) -> Result<(), Error> {
    while answer.try_next().await?.is_some() {}
    Ok(())
}

impl Session for SqlServerSession {
    fn begin<'a>(
        &'a mut self,
        _insert: &'a Insert,
        settings: Settings<'a>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.limit = settings.timeout;
            if let Some(level) = level(settings.isolation) {
                self.on(self.statement_limit(), async |client| {
                    client.begin_transaction_with_isolation(level).await
                })
                .await?;
                self.in_transaction = true;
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
            let mut query = Query::new(insert.dialect.insert_text(
                &insert.table,
                &insert.names,
                rows,
            ));
            let types = insert.types.iter().cycle();
            for (parameter, column) in values.iter().zip(types) {
                query.bind(value(parameter, column.as_ref())?);
            }
            self.on(self.statement_limit(), async |client| {
                query.execute(client).await.map(drop)
            })
            .await
        })
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        Box::pin(async move {
            if !std::mem::take(&mut self.in_transaction) {
                return Ok(());
            }
            // Stopping a commit that takes long would only make its result unknown.
            self.on(self.socket, async |client| {
                client.commit_transaction().await
            })
            .await
            .map_err(|error| {
                if rolled_back(error.number()) {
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
            self.on(self.socket, async |client| {
                client.rollback_transaction().await
            })
            .await
        })
    }

    fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            if let Some(client) = self.client {
                let _ = tokio::time::timeout(GOODBYE, guarded(client.close())).await;
            }
        })
    }

    fn limit(&mut self, seconds: u64) -> BoxFuture<'_, Result<(), ServerError>> {
        self.limit = (seconds > 0).then(|| Duration::from_secs(seconds));
        Box::pin(async { Ok(()) })
    }

    fn run<'a>(&'a mut self, text: &'a str) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(self.on(self.statement_limit(), async move |client| {
            drain(client.simple_query(text).await?).await
        }))
    }

    fn columns<'a>(&'a mut self, text: &'a str) -> BoxFuture<'a, Result<Vec<String>, ServerError>> {
        Box::pin(self.on(self.statement_limit(), async move |client| {
            let mut answer = client.simple_query(text).await?;
            let names = answer
                .columns()
                .await?
                .unwrap_or_default()
                .iter()
                .map(|column| column.name().to_owned())
                .collect();
            drain(answer).await?;
            Ok(names)
        }))
    }
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
