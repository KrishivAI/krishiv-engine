// SPDX-License-Identifier: Apache-2.0
//! What a write asks of a signed-in session, whatever the database.
//!
//! A session moves its own bytes: its futures need nothing else to be polled. Dropping it closes the
//! connection, and the server then rolls back whatever was not committed.

use std::error::Error;

use futures::future::BoxFuture;

use super::encode::Parameter;
use super::transaction::{Insert, MAX_INSERT_BYTES, Settings};

/// A refusal of the server or a failure of the driver. The text holds no secret and no value of a row.
#[derive(Debug, thiserror::Error)]
#[error("{text}")]
pub struct ServerError {
    text: String,
    state: Option<String>,
    number: Option<u32>,
    #[source]
    source: Box<dyn Error + Send + Sync>,
}

impl ServerError {
    /// `state` is given exactly when the server answered.
    pub fn new(
        text: String,
        state: Option<String>,
        number: Option<u32>,
        source: impl Into<Box<dyn Error + Send + Sync>>,
    ) -> Self {
        Self {
            text,
            state,
            number,
            source: source.into(),
        }
    }

    /// The SQLSTATE; nothing when no answer came.
    #[must_use]
    pub fn state(&self) -> Option<&str> {
        self.state.as_deref()
    }

    /// The database's own error number.
    #[must_use]
    pub fn number(&self) -> Option<u32> {
        self.number
    }
}

/// Why a commit did not succeed.
#[derive(Debug)]
pub enum CommitError {
    /// Nothing was stored.
    RolledBack(ServerError),
    /// The rows may be stored, so the commit must not be sent again.
    Unknown(ServerError),
}

/// One signed-in session.
pub trait Session: Send {
    /// Applies the settings and starts the transaction of `insert`.
    fn begin<'a>(
        &'a mut self,
        insert: &'a Insert,
        settings: Settings<'a>,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Sends one insert of `rows` rows, whose values follow each other row by row.
    fn insert<'a>(
        &'a mut self,
        insert: &'a Insert,
        values: &'a [Parameter<'a>],
        rows: usize,
    ) -> BoxFuture<'a, Result<(), ServerError>>;

    /// Commits. The request is sent once; without a transaction there is nothing to send.
    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>>;

    /// Rolls back; without a transaction there is nothing to do.
    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>>;

    /// Says goodbye to the server, within a bounded time.
    fn close(self: Box<Self>) -> BoxFuture<'static, ()>;

    /// Limits how long each later statement may run.
    fn limit(&mut self, seconds: u64) -> BoxFuture<'_, Result<(), ServerError>>;

    /// Runs one statement; its rows are ignored. PostgreSQL and MySQL refuse a text that holds more.
    /// SQL Server reads it as a batch and nothing refuses a second statement, as with Spark's writer.
    fn run<'a>(&'a mut self, text: &'a str) -> BoxFuture<'a, Result<(), ServerError>>;

    /// The column names of a query, which is prepared and not run.
    fn columns<'a>(&'a mut self, text: &'a str) -> BoxFuture<'a, Result<Vec<String>, ServerError>>;

    /// The most bytes of values one insert may hold.
    fn max_bytes(&self) -> usize {
        MAX_INSERT_BYTES
    }
}
