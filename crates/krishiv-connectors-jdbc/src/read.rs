// SPDX-License-Identifier: Apache-2.0
//! One read on one session: the columns of the source, then its rows as record batches
//! (design 3, 3.1).
//!
//! A session is used for one read and never again. A read that stops before the server is done
//! sends a cancel request and closes the session.

use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::StreamExt as _;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_postgres::types::{Kind, Type};
use tokio_postgres::{CancelToken, Client, CopyOutStream};

use crate::batch::{BatchError, Batches, ReadAs};
use crate::clock::Clock;
use crate::connect::{ConnectError, Target, cancel, cause, connect};
use crate::copy::{CopyError, CopyRows};
use crate::dial::DialError;
use crate::limits::Memory;
use crate::options::Options;
use crate::sql::Statement;
use crate::types::Decoder;

/// Why a read stopped. No message holds the password.
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    /// No session, or the server or one of the stream checks refused.
    #[error(transparent)]
    Session(#[from] ConnectError),
    /// The text parses but answers no rows, so it is not a query.
    #[error("the text to read from the Postgres server is not a query: it returns no rows")]
    NotRows,
    /// `fetchsize` is negative, which Spark refuses when rows are read.
    #[error("Invalid value `{0}` for parameter `fetchsize`. The minimum value is 0.")]
    FetchSize(i32),
    /// The `queryTimeout` ran out.
    #[error("canceling statement due to the query timeout of {0} seconds")]
    TimedOut(i32),
    /// The time the session was given is over ([`Guard::until`]).
    #[error("the time given to this session with the Postgres server is over")]
    Expired,
    /// The server expects more rows than the read may take ([`Guard::max_estimated_rows`]).
    #[error("the Postgres server expects {estimated} rows, over the limit of {limit}")]
    TooManyRows {
        /// The rows the server's planner expects.
        estimated: u64,
        /// The limit in force.
        limit: u64,
    },
    /// The read has a row limit and the server's plan names no number of rows.
    #[error("the Postgres server gave no estimate of the rows to read")]
    NoEstimate,
    /// A column no longer has the type it was described with, so its bytes would be misread.
    #[error("the columns to read from the Postgres server changed since they were described")]
    ColumnsChanged,
    /// A session with limits was asked to run the caller's `sessionInitStatement`, which could write
    /// before the limits hold, or end the transaction that sets them.
    #[error("a session with limits runs no `sessionInitStatement`")]
    InitStatement,
    /// The `COPY` stream is not what it should be.
    #[error(transparent)]
    Copy(#[from] CopyError),
    /// A row does not fit its columns.
    #[error(transparent)]
    Batch(#[from] BatchError),
}

impl ReadError {
    /// What went wrong as one fixed word, for a caller that shows neither the server's address nor
    /// its text.
    #[must_use]
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Session(error) => session_reason(error),
            _ => "server_error",
        }
    }

    /// The SQLSTATE the server gave, when it gave a well-formed one.
    #[must_use]
    pub fn sqlstate(&self) -> Option<&str> {
        let Self::Session(ConnectError::Server(error)) = self else {
            return None;
        };
        error
            .code()
            .map(tokio_postgres::error::SqlState::code)
            .filter(|state| {
                state.len() == 5
                    && state
                        .bytes()
                        .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase())
            })
    }
}

fn session_reason(error: &ConnectError) -> &'static str {
    match error {
        ConnectError::Dial(DialError::Lookup(_)) => "dns_failed",
        ConnectError::Dial(DialError::Refused) => "egress_refused",
        ConnectError::Dial(DialError::Connect(error))
            if error.kind() == std::io::ErrorKind::TimedOut =>
        {
            "tcp_timeout"
        }
        ConnectError::Dial(DialError::Connect(_)) => "tcp_refused",
        ConnectError::TimedOut(_) => "tcp_timeout",
        ConnectError::Tls(error) if wrong_name(error) => "tls_name_mismatch",
        ConnectError::NoTls | ConnectError::Setup(_) | ConnectError::Tls(_) => "tls_failed",
        ConnectError::SignIn(_) => "auth_method_refused",
        ConnectError::Limit(_) => "server_error",
        ConnectError::Server(error) => {
            match error.code().map(tokio_postgres::error::SqlState::code) {
                Some(state) if state.starts_with("28") => "auth_failed",
                Some("3D000") => "database_missing",
                Some("42501") => "permission_denied",
                _ => "server_error",
            }
        }
    }
}

/// Whether the certificate is good and made for another host.
fn wrong_name(error: &std::io::Error) -> bool {
    use rustls::CertificateError::{NotValidForName, NotValidForNameContext};
    matches!(
        error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<rustls::Error>()),
        Some(rustls::Error::InvalidCertificate(
            NotValidForName | NotValidForNameContext { .. }
        ))
    )
}

impl From<tokio_postgres::Error> for ReadError {
    fn from(error: tokio_postgres::Error) -> Self {
        Self::Session(cause(error))
    }
}

/// What a session may do, for a caller that lends it. The default sets no limit.
#[derive(Debug, Clone, Copy, Default)]
pub struct Guard {
    /// Every statement runs in a read-only transaction.
    pub read_only: bool,
    /// The longest one statement may run. The server is told too, so it stops without us.
    pub statement_timeout: Option<Duration>,
    /// The most rows the server's planner may expect; asked before any row is read.
    pub max_estimated_rows: Option<u64>,
    /// When the session is closed, whether it is in use or not.
    pub until: Option<Instant>,
}

impl Guard {
    /// Whether the server is told of a limit, which then holds for one transaction.
    fn limits_server(&self) -> bool {
        self.read_only || self.statement_timeout.is_some()
    }

    /// What opens a transaction under this guard.
    fn begin(&self) -> String {
        let mut text = String::from(if self.read_only {
            "BEGIN READ ONLY"
        } else {
            "BEGIN"
        });
        if let Some(timeout) = self.statement_timeout {
            // 0 would mean no limit; the setting is a 32-bit number of milliseconds.
            let millis = timeout.as_millis().clamp(1, i32::MAX.unsigned_abs().into());
            // Not a startup option: a connection pooler refuses those it does not know.
            text.push_str(&format!("; SET LOCAL statement_timeout = {millis}"));
        }
        text
    }
}

/// One column of what is read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Described {
    /// Its name as the server holds it.
    pub name: String,
    /// The type of its values, or of their elements for an array; domains are resolved.
    pub type_oid: u32,
    /// The type's modifier, `-1` when it has none.
    pub modifier: i32,
    /// How many dimensions it has: 0 for a value that is not an array.
    pub dimensions: usize,
}

impl Described {
    /// How the column's values are decoded. For [`Decoder::ServerText`] the statement asks for the
    /// text ([`crate::sql::Select`]); an array of such elements is then read as [`Decoder::Text`].
    #[must_use]
    pub fn decoder(&self) -> Decoder {
        Decoder::of(self.type_oid, self.modifier, self.dimensions > 0)
    }
}

/// The type a domain is over, or `kind` itself.
fn base(mut kind: &Type) -> &Type {
    while let Kind::Domain(under) = kind.kind() {
        kind = under;
    }
    kind
}

/// The type of a column's values, or of its elements, and whether it is an array; domains are
/// resolved.
fn values(kind: &Type) -> (&Type, bool) {
    let kind = base(kind);
    match kind.kind() {
        Kind::Array(element) => (base(element), true),
        _ => (kind, false),
    }
}

/// Whether a column that `now` decodes may be read as `expected`. A `numeric` names its own scale,
/// so without `exact` another precision is rounded, as Spark does.
fn readable(expected: Decoder, now: Decoder, exact: bool) -> bool {
    match (expected, now) {
        (Decoder::Numeric { .. }, Decoder::Numeric { .. }) if !exact => true,
        _ => expected == now,
    }
}

/// What stops the server's work when a read is given up.
struct Stop {
    /// Without its password, which a cancel request does not need.
    target: Target,
    address: SocketAddr,
    encrypted: bool,
    token: CancelToken,
}

/// An open session that has read nothing yet.
pub struct Reader {
    client: Client,
    driver: JoinHandle<()>,
    stop: Option<Stop>,
    guard: Guard,
}

impl std::fmt::Debug for Reader {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Reader").finish_non_exhaustive()
    }
}

impl Reader {
    /// Cancels what the server runs for us and closes the session, which is of no further use.
    fn give_up(&mut self) {
        // Set only while the server works for us: ask it to stop, on a connection of its own.
        if let Some(stop) = self.stop.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                // The session is closed whatever becomes of the request.
                let _ = cancel(&stop.target, stop.address, stop.encrypted, stop.token).await;
            });
        }
        self.driver.abort();
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.give_up();
    }
}

impl Reader {
    /// Opens a session for one read, as [`connect`] does, and drives it on the current runtime.
    ///
    /// # Errors
    /// [`ReadError::Session`].
    pub async fn open<M>(
        target: &Target,
        allowed: impl Fn(IpAddr) -> bool,
        memory: M,
    ) -> Result<Self, ReadError>
    where
        M: Memory + Unpin + Send + 'static,
    {
        Self::open_with(target, allowed, memory, Guard::default()).await
    }

    /// [`Reader::open`] for a session that `guard` limits.
    ///
    /// # Errors
    /// [`ReadError::Session`], [`ReadError::Expired`].
    pub async fn open_with<M>(
        target: &Target,
        allowed: impl Fn(IpAddr) -> bool,
        memory: M,
        guard: Guard,
    ) -> Result<Self, ReadError>
    where
        M: Memory + Unpin + Send + 'static,
    {
        let session = before(guard.until.map(|at| (Ends::Session, at)), async {
            Ok(connect(target, allowed, memory).await?)
        })
        .await?;
        let token = session.client.cancel_token();
        let connection = session.connection;
        let driver = tokio::spawn(async move {
            // A failure reaches whoever waits for an answer through the client.
            match guard.until {
                None => drop(connection.await),
                // Also while nobody asks for rows: the socket closes with the connection.
                Some(at) => drop(tokio::time::timeout_at(at, connection).await),
            }
        });
        Ok(Self {
            client: session.client,
            driver,
            stop: Some(Stop {
                target: Target {
                    password: None,
                    ..target.clone()
                },
                address: session.address,
                encrypted: session.encrypted,
                token,
            }),
            guard,
        })
    }

    /// Closes a session on which nothing runs any more, so the server is asked to stop nothing.
    pub fn close(mut self) {
        self.stop = None;
    }

    /// The columns of the source `options` name. The statement is parsed and not executed, within
    /// the `queryTimeout`.
    ///
    /// # Errors
    /// [`ReadError`].
    pub async fn describe(&mut self, options: &Options) -> Result<Vec<Described>, ReadError> {
        let described = before(deadline(options, &self.guard), async {
            if self.guard.limits_server() {
                self.client.batch_execute(&self.guard.begin()).await?;
            }
            let statement = self
                .client
                .prepare(Statement::schema(options).inner())
                .await?;
            if statement.columns().is_empty() {
                return Err(ReadError::NotRows);
            }
            let mut columns = Vec::with_capacity(statement.columns().len());
            for column in statement.columns() {
                let (kind, array) = values(column.type_());
                let dimensions = if array {
                    self.dimensions(column.table_oid(), column.column_id())
                        .await?
                } else {
                    0
                };
                columns.push(Described {
                    name: column.name().to_owned(),
                    type_oid: kind.oid(),
                    modifier: column.type_modifier(),
                    dimensions,
                });
            }
            Ok(columns)
        })
        .await;
        if matches!(described, Err(ReadError::TimedOut(_) | ReadError::Expired)) {
            self.give_up();
        }
        described
    }

    /// `attndims` of the table column an array comes from; 1 when the catalog says nothing.
    async fn dimensions(
        &mut self,
        table: Option<u32>,
        column: Option<i16>,
    ) -> Result<usize, ReadError> {
        let (Some(table), Some(column)) = (table, column) else {
            return Ok(1);
        };
        let row = self
            .client
            .query_opt(
                "SELECT attndims::pg_catalog.int4 FROM pg_catalog.pg_attribute \
                 WHERE attrelid = $1 AND attnum = $2",
                &[&table, &column],
            )
            .await?;
        let found: i32 = match row {
            Some(row) => row.try_get(0)?,
            None => 0,
        };
        Ok(usize::try_from(found).unwrap_or(0).max(1))
    }

    /// Refuses a statement whose columns `found` are not read as `expected` any more. `converted`
    /// says that it asks for the text of a column without a decoder, rather than for the column.
    fn check(
        &self,
        found: &[&tokio_postgres::Column],
        expected: &[ReadAs],
        converted: bool,
    ) -> Result<(), ReadError> {
        let same = found.len() == expected.len()
            && found.iter().zip(expected).all(|(column, read)| {
                let (kind, array) = values(column.type_());
                let now = Decoder::of(kind.oid(), column.type_modifier(), array);
                let expected = match read.decoder {
                    Decoder::ServerText if converted => Decoder::Text,
                    decoder => decoder,
                };
                array == (read.dimensions > 0)
                    && readable(expected, now, self.guard.limits_server())
            });
        if same {
            Ok(())
        } else {
            Err(ReadError::ColumnsChanged)
        }
    }

    /// How many rows the server's planner expects `statement` to return.
    async fn estimate(&self, statement: &Statement) -> Result<u64, ReadError> {
        let plan = self
            .client
            .query(&format!("EXPLAIN {}", statement.inner()), &[])
            .await?;
        let first: &str = match plan.first() {
            Some(row) => row.try_get(0)?,
            None => "",
        };
        planned_rows(first).ok_or(ReadError::NoEstimate)
    }

    /// Starts reading `statement`, whose columns are `columns` in order and make `schema`. A batch
    /// ends at `max_rows` rows or about `max_bytes` bytes.
    ///
    /// The text is parsed alone, in the transaction that then runs it, and must return rows of the
    /// types `columns` were described with: they may have changed since. A column asked for as text
    /// hides its type, so the source's own columns are parsed before. What is parsed locks its
    /// tables, so they do not change before the `COPY`.
    ///
    /// # Errors
    /// [`ReadError`].
    pub async fn rows(
        self,
        options: &Options,
        statement: &Statement,
        schema: SchemaRef,
        columns: &[ReadAs],
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<Rows, ReadError> {
        if options.fetch_size < 0 {
            return Err(ReadError::FetchSize(options.fetch_size));
        }
        if options.session_init_statement.is_some() && self.guard.limits_server() {
            return Err(ReadError::InitStatement);
        }
        let batches = Batches::new(schema, columns, max_rows, max_bytes)?;
        let max_row = self.stop.as_ref().map_or(0, |stop| stop.target.max_message);
        let deadline = deadline(options, &self.guard);
        let started = before(deadline, async {
            if let Some(init) = &options.session_init_statement {
                self.client.execute(init.as_str(), &[]).await?;
            }
            self.client.batch_execute(&self.guard.begin()).await?;
            if let Some((source, names)) = statement.source() {
                let source = self.client.prepare(source).await?;
                let named = |name: &String| source.columns().iter().find(|c| c.name() == name);
                let found: Option<Vec<_>> = names.iter().map(named).collect();
                self.check(&found.ok_or(ReadError::ColumnsChanged)?, columns, false)?;
            }
            let parsed = self.client.prepare(statement.inner()).await?;
            if parsed.columns().is_empty() {
                return Err(ReadError::NotRows);
            }
            // With no column of its own, as for a count, the statement still returns a row each.
            if !columns.is_empty() {
                let found: Vec<_> = parsed.columns().iter().collect();
                self.check(&found, columns, true)?;
            }
            if let Some(limit) = self.guard.max_estimated_rows {
                let estimated = self.estimate(statement).await?;
                if estimated > limit {
                    return Err(ReadError::TooManyRows { estimated, limit });
                }
            }
            let stream = self.client.copy_out(statement.copy().as_str()).await?;
            Ok(Box::pin(stream))
        })
        .await?;
        Ok(Rows {
            reader: self,
            stream: Some(started),
            // A count's rows hold the one value of `SELECT 1`.
            copy: CopyRows::new(columns.len().max(1), max_row),
            batches,
            ready: VecDeque::new(),
            deadline,
        })
    }
}

/// The rows the first line of a plan names, as in `Seq Scan on t  (cost=0.00..1.05 rows=5 width=4)`.
/// The last `rows=` counts: a table's name comes before it.
fn planned_rows(line: &str) -> Option<u64> {
    let (_, after) = line.rsplit_once(" rows=")?;
    after.split(' ').next()?.parse().ok()
}

/// What is over when the time runs out.
#[derive(Debug, Clone, Copy)]
enum Ends {
    /// The statement, after this many seconds.
    Statement(i32),
    /// The whole session.
    Session,
}

impl From<Ends> for ReadError {
    fn from(ends: Ends) -> Self {
        match ends {
            Ends::Statement(seconds) => Self::TimedOut(seconds),
            Ends::Session => Self::Expired,
        }
    }
}

/// When a statement begun now is given up: the first of the `queryTimeout` (none for 0), the
/// guard's own time and the end of the session.
fn deadline(options: &Options, guard: &Guard) -> Option<(Ends, Instant)> {
    let asked = u64::try_from(options.query_timeout)
        .ok()
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs);
    let statement = asked.into_iter().chain(guard.statement_timeout).min();
    let statement = statement.map(|time| {
        let seconds = i32::try_from(time.as_secs()).unwrap_or(i32::MAX);
        (Ends::Statement(seconds), Instant::now() + time)
    });
    let session = guard.until.map(|at| (Ends::Session, at));
    session
        .into_iter()
        .chain(statement)
        .min_by_key(|(_, at)| *at)
}

/// `work`, given up at the deadline.
async fn before<T>(
    deadline: Option<(Ends, Instant)>,
    work: impl Future<Output = Result<T, ReadError>>,
) -> Result<T, ReadError> {
    match deadline {
        None => work.await,
        Some((ends, at)) => match tokio::time::timeout_at(at, work).await {
            Err(_) => Err(ends.into()),
            // The driver closes an expired session itself, which can be seen here first.
            Ok(Err(_)) if matches!(ends, Ends::Session) && at <= Instant::now() => Err(ends.into()),
            Ok(done) => done,
        },
    }
}

/// The rows of a read. Dropping it before the end cancels the read on the server.
pub struct Rows {
    reader: Reader,
    /// `None` once the server has sent everything, or the read failed.
    stream: Option<Pin<Box<CopyOutStream>>>,
    copy: CopyRows,
    batches: Batches,
    ready: VecDeque<RecordBatch>,
    deadline: Option<(Ends, Instant)>,
}

impl std::fmt::Debug for Rows {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Rows").finish_non_exhaustive()
    }
}

impl Rows {
    /// The next batch, or `None` after the last one. After an error there are no more.
    ///
    /// # Errors
    /// [`ReadError`].
    pub async fn next_batch(
        &mut self,
        clock: &Clock<'_>,
    ) -> Result<Option<RecordBatch>, ReadError> {
        loop {
            if let Some(batch) = self.ready.pop_front() {
                return Ok(Some(batch));
            }
            let Some(stream) = self.stream.as_mut() else {
                return Ok(None);
            };
            let step = match before(self.deadline, async { Ok(stream.next().await) }).await {
                Ok(Some(Ok(chunk))) => self.take(&chunk, clock),
                Ok(Some(Err(error))) => Err(error.into()),
                Ok(None) => self.end().await,
                Err(error) => Err(error),
            };
            if let Err(error) = step {
                self.stream = None;
                self.ready.clear();
                // Now, not when the caller drops us: after a timeout the query still runs.
                self.reader.give_up();
                return Err(error);
            }
        }
    }

    fn take(&mut self, chunk: &[u8], clock: &Clock<'_>) -> Result<(), ReadError> {
        let Self {
            copy,
            batches,
            ready,
            ..
        } = self;
        copy.push(chunk, |row| {
            ready.extend(batches.push(&row, clock)?);
            Ok::<_, ReadError>(())
        })
    }

    /// The end of the stream: the last batch, and the transaction is committed as Spark's is.
    async fn end(&mut self) -> Result<(), ReadError> {
        self.copy.finish()?;
        before(self.deadline, async {
            Ok(self.reader.client.batch_execute("COMMIT").await?)
        })
        .await?;
        // Nothing runs on the server any more, so there is nothing to cancel.
        self.reader.stop = None;
        self.stream = None;
        self.ready.extend(self.batches.finish()?);
        Ok(())
    }
}

#[cfg(test)]
#[path = "read_tests.rs"]
pub(crate) mod tests;
