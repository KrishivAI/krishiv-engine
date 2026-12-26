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
    /// The `COPY` stream is not what it should be.
    #[error(transparent)]
    Copy(#[from] CopyError),
    /// A row does not fit its columns.
    #[error(transparent)]
    Batch(#[from] BatchError),
}

impl From<tokio_postgres::Error> for ReadError {
    fn from(error: tokio_postgres::Error) -> Self {
        Self::Session(cause(error))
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

/// What stops the server's work when a read is given up.
struct Stop {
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
        let session = connect(target, allowed, memory).await?;
        let token = session.client.cancel_token();
        let connection = session.connection;
        let driver = tokio::spawn(async move {
            // A failure reaches whoever waits for an answer through the client.
            let _ = connection.await;
        });
        Ok(Self {
            client: session.client,
            driver,
            stop: Some(Stop {
                target: target.clone(),
                address: session.address,
                encrypted: session.encrypted,
                token,
            }),
        })
    }

    /// The columns of the source `options` name. The statement is parsed and not executed, within
    /// the `queryTimeout`.
    ///
    /// # Errors
    /// [`ReadError`].
    pub async fn describe(&mut self, options: &Options) -> Result<Vec<Described>, ReadError> {
        let described = before(deadline(options), async {
            let statement = self
                .client
                .prepare(Statement::schema(options).inner())
                .await?;
            if statement.columns().is_empty() {
                return Err(ReadError::NotRows);
            }
            let mut columns = Vec::with_capacity(statement.columns().len());
            for column in statement.columns() {
                let kind = base(column.type_());
                let (kind, dimensions) = match kind.kind() {
                    Kind::Array(element) => {
                        let dimensions = self.dimensions(column.table_oid(), column.column_id());
                        (base(element), dimensions.await?)
                    }
                    _ => (kind, 0),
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
        if matches!(described, Err(ReadError::TimedOut(_))) {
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

    /// Starts reading `statement`, whose columns are `columns` in order and make `schema`. A batch
    /// ends at `max_rows` rows or about `max_bytes` bytes.
    ///
    /// The text is parsed alone, in the transaction that then runs it, and must return rows.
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
        let batches = Batches::new(schema, columns, max_rows, max_bytes)?;
        let max_row = self.stop.as_ref().map_or(0, |stop| stop.target.max_message);
        let deadline = deadline(options);
        let started = before(deadline, async {
            if let Some(init) = &options.session_init_statement {
                self.client.execute(init.as_str(), &[]).await?;
            }
            self.client.batch_execute("BEGIN").await?;
            // With no column of its own, as for a count, the statement still returns a row each.
            if self
                .client
                .prepare(statement.inner())
                .await?
                .columns()
                .is_empty()
            {
                return Err(ReadError::NotRows);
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

/// When a statement of `options` begun now is given up, with its `queryTimeout`; none for 0.
fn deadline(options: &Options) -> Option<(i32, Instant)> {
    let seconds = u64::try_from(options.query_timeout).ok()?;
    (seconds > 0).then(|| {
        let at = Instant::now() + Duration::from_secs(seconds);
        (options.query_timeout, at)
    })
}

/// `work`, given up at the deadline.
async fn before<T>(
    deadline: Option<(i32, Instant)>,
    work: impl Future<Output = Result<T, ReadError>>,
) -> Result<T, ReadError> {
    match deadline {
        None => work.await,
        Some((seconds, at)) => tokio::time::timeout_at(at, work)
            .await
            .map_err(|_| ReadError::TimedOut(seconds))?,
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
    deadline: Option<(i32, Instant)>,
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
mod tests;
