// SPDX-License-Identifier: Apache-2.0
//! Queries to the server, over a byte stream that the caller opened.
//!
//! [`Connect`] and [`Session`] are all the rest of the module knows of the driver, so its tests need no server. The
//! server's own error text can hold values of a row, so a [`QueryError`] has only the error's number.

use std::fmt;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::io::{AsyncRead, AsyncWrite};
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryStreamExt};
use tiberius::{AuthMethod, Client, ColumnData, Config, EncryptionLevel, ToSql};

pub use tiberius::Row;

use super::position::CommitLsn;

/// How long the server may take to answer a query, and between two rows of the answer.
pub const ANSWER: Duration = Duration::from_secs(120);

/// A query failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueryError {
    /// The caller could not open the connection.
    #[error("no connection to the server: {0}")]
    Connect(String),
    /// The connection was lost, or an answer could not be read.
    #[error("the connection to the server failed: {0}")]
    Lost(&'static str),
    /// The server refused the statement.
    #[error("the server answered with error {0}")]
    Server(u32),
    /// The server sent the connection elsewhere. The caller checks that address before it goes there.
    #[error("the server is at {host}:{port}")]
    Moved {
        /// The other server.
        host: String,
        /// Its port.
        port: u16,
    },
    /// No answer in time.
    #[error("the server did not answer in time")]
    Timeout,
    /// The answer has another form than the statement gives.
    #[error("the server's answer has an unexpected form: {0}")]
    Answer(&'static str),
}

impl From<tiberius::error::Error> for QueryError {
    fn from(error: tiberius::error::Error) -> Self {
        use tiberius::error::Error;
        match error {
            Error::Server(error) => Self::Server(error.code()),
            Error::Routing { host, port } => Self::Moved { host, port },
            Error::Io { .. } => Self::Lost("it was closed"),
            Error::Tls(_) => Self::Lost("TLS was refused"),
            _ => Self::Lost("an answer could not be read"),
        }
    }
}

/// A value of a statement's parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Param {
    /// A commit.
    Lsn(CommitLsn),
    /// A name.
    Text(String),
    /// A number.
    Int(i64),
}

impl ToSql for Param {
    fn to_sql(&self) -> ColumnData<'_> {
        match self {
            Self::Lsn(lsn) => ColumnData::Binary(Some(lsn.0.as_slice().into())),
            Self::Text(text) => ColumnData::String(Some(text.as_str().into())),
            Self::Int(number) => ColumnData::I64(Some(*number)),
        }
    }
}

/// The rows of an answer.
pub type Rows<'a> = BoxStream<'a, Result<Row, QueryError>>;

/// One connection.
pub trait Session: Send {
    /// Runs a query with parameters `@P1`, `@P2`, ...
    fn query<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Param],
    ) -> BoxFuture<'a, Result<Rows<'a>, QueryError>>;

    /// Runs statements whose settings and transaction stay with the connection.
    fn run<'a>(&'a mut self, sql: &'a str) -> BoxFuture<'a, Result<(), QueryError>>;
}

/// Opens connections to one database. The caller checks the address and gives the login.
pub trait Connect: Send + Sync {
    /// Opens a connection.
    fn connect(&self) -> BoxFuture<'_, Result<Box<dyn Session>, QueryError>>;
}

impl<S> Session for Client<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    fn query<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Param],
    ) -> BoxFuture<'a, Result<Rows<'a>, QueryError>> {
        async move {
            let params: Vec<&dyn ToSql> = params.iter().map(|p| p as &dyn ToSql).collect();
            let answer =
                within(Client::query(self, sql, &params).map(|r| r.map_err(QueryError::from)))
                    .await?;
            Ok(answer.into_row_stream().map_err(QueryError::from).boxed())
        }
        .boxed()
    }

    fn run<'a>(&'a mut self, sql: &'a str) -> BoxFuture<'a, Result<(), QueryError>> {
        async move {
            within(async {
                self.simple_query(sql).await?.into_results().await?;
                Ok(())
            })
            .await
        }
        .boxed()
    }
}

/// Who signs in, and where.
#[derive(Clone)]
pub struct Login {
    /// The server's name, which its certificate must have.
    pub host: String,
    /// The database.
    pub database: String,
    /// The SQL login.
    pub user: String,
    /// Its password.
    pub password: String,
    /// A certificate authority to trust besides the system's, as PEM.
    pub ca: Option<Vec<u8>>,
}

impl fmt::Debug for Login {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Login")
            .field("host", &self.host)
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

/// Signs in over `stream`, which the caller opened to a checked address. Always with TLS, and never without a check of
/// the certificate.
///
/// # Errors
/// When the server refuses, or answers that the database is at another address ([`QueryError::Moved`]).
pub async fn sign_in<S>(login: &Login, stream: S) -> Result<Box<dyn Session>, QueryError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut config = Config::new();
    config.host(&login.host);
    config.database(&login.database);
    config.application_name("krishiv");
    config.encryption(EncryptionLevel::Required);
    // Every answer has its limit here ([`ANSWER`]); the driver's own, 30 s, would end a long read before it.
    config.command_timeout(None);
    if let Some(ca) = &login.ca {
        config.trust_cert_ca_bundle(ca.clone());
    }
    config.authentication(AuthMethod::sql_server(&login.user, &login.password));
    let client =
        within(Client::connect(config, stream).map(|r| r.map_err(QueryError::from))).await?;
    Ok(Box::new(client))
}

/// Waits for the server, but not for ever.
pub(super) async fn within<T>(
    answer: impl Future<Output = Result<T, QueryError>>,
) -> Result<T, QueryError> {
    tokio::time::timeout(ANSWER, answer)
        .await
        .map_err(|_| QueryError::Timeout)?
}

/// The next row of an answer.
pub(super) async fn next(rows: &mut Rows<'_>) -> Result<Option<Row>, QueryError> {
    within(rows.next().map(Option::transpose)).await
}

/// All rows of a short answer.
pub(super) async fn all(
    session: &mut dyn Session,
    sql: &str,
    params: &[Param],
) -> Result<Vec<Row>, QueryError> {
    let mut rows = within(session.query(sql, params)).await?;
    let mut all = Vec::new();
    while let Some(row) = next(&mut rows).await? {
        all.push(row);
    }
    Ok(all)
}

/// A value of a row as the client gives it.
pub(super) fn cell(row: &Row, at: usize) -> Result<&ColumnData<'static>, QueryError> {
    row.get_column_data(at)
        .map_err(|_| QueryError::Answer("a column is missing"))
}

/// A text of a row.
pub(super) fn text(row: &Row, at: usize) -> Result<Option<&str>, QueryError> {
    match cell(row, at)? {
        ColumnData::String(text) => Ok(text.as_deref()),
        _ => Err(QueryError::Answer("a text was expected")),
    }
}

/// A number of a row.
pub(super) fn number(row: &Row, at: usize) -> Result<Option<i64>, QueryError> {
    match cell(row, at)? {
        ColumnData::U8(n) => Ok(n.map(i64::from)),
        ColumnData::I16(n) => Ok(n.map(i64::from)),
        ColumnData::I32(n) => Ok(n.map(i64::from)),
        ColumnData::I64(n) => Ok(*n),
        ColumnData::Bit(n) => Ok(n.map(i64::from)),
        _ => Err(QueryError::Answer("a number was expected")),
    }
}

/// Whether a number of a row is 1.
pub(super) fn flag(row: &Row, at: usize) -> Result<bool, QueryError> {
    Ok(number(row, at)? == Some(1))
}

/// Bytes of a row.
pub(super) fn bytes(row: &Row, at: usize) -> Result<Option<&[u8]>, QueryError> {
    match cell(row, at)? {
        ColumnData::Binary(bytes) => Ok(bytes.as_deref()),
        _ => Err(QueryError::Answer("bytes were expected")),
    }
}

/// An LSN of a row; NULL and zero are both "none".
pub(super) fn lsn(row: &Row, at: usize) -> Result<Option<CommitLsn>, QueryError> {
    bytes(row, at)?
        .map(|bytes| CommitLsn::read(bytes).ok_or(QueryError::Answer("an LSN was expected")))
        .transpose()
        .map(|lsn| lsn.filter(|lsn| !lsn.is_zero()))
}

/// A value that the statement always gives.
pub(super) fn given<T>(value: Option<T>) -> Result<T, QueryError> {
    value.ok_or(QueryError::Answer("a value is NULL"))
}

/// A name in brackets, for a statement.
pub(super) fn quoted(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quoted_name_cannot_end_early() {
        assert_eq!(quoted("a]; DROP TABLE b--"), "[a]]; DROP TABLE b--]");
    }

    #[test]
    fn a_login_never_shows_its_password() {
        let login = Login {
            host: "db".into(),
            database: "shop".into(),
            user: "reader".into(),
            password: "secret".into(),
            ca: None,
        };
        assert!(!format!("{login:?}").contains("secret"));
    }

    #[test]
    fn parameters_are_bound_and_never_part_of_the_statement() {
        let lsn = CommitLsn([1; 10]);
        assert!(matches!(
            Param::Lsn(lsn).to_sql(),
            ColumnData::Binary(Some(bytes)) if bytes.as_ref() == [1; 10]
        ));
        assert!(matches!(
            Param::Text("a'b".into()).to_sql(),
            ColumnData::String(Some(text)) if text == "a'b"
        ));
    }
}
