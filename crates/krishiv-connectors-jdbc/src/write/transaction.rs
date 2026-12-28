// SPDX-License-Identifier: Apache-2.0
//! The rows of one partition, in one transaction (design 0.4 jdbc §2; Spark's `savePartition`).
//!
//! Nothing is retried: the caller rolls back, or drops the transaction, when a call fails. Dropping it
//! closes the connection, and the server then rolls back whatever was not committed.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::ArrayRef;

use super::encode::{EncodeError, Parameter, parameter};
use super::options::Isolation;
use super::session::{CommitError, ServerError, Session};
use crate::clock::Clock;
use crate::dialect::{ColumnType, Dialect};

/// The values one insert holds before it is sent, however few rows they are. The driver copies them
/// once more to send them. One row that is larger still goes alone.
pub const MAX_INSERT_BYTES: usize = 8 << 20;

/// Why the rows of a partition were not written.
#[derive(Debug, thiserror::Error)]
pub enum TransactionError {
    /// A value cannot be sent.
    #[error(transparent)]
    Encode(#[from] EncodeError),
    /// The server or the driver refused, and no row was kept.
    #[error("{0}")]
    Server(#[source] ServerError),
    /// An earlier insert failed or was given up, so there is nothing to commit.
    #[error("an insert of this transaction did not finish")]
    Unfinished,
    /// `COMMIT` gave no clear answer: the rows may be there. It must not be tried again.
    #[error("the state of the commit is unknown: {0}")]
    CommitUnknown(#[source] ServerError),
}

/// What every insert of a partition has in common.
#[derive(Debug, Clone)]
pub struct Insert {
    /// Writes the statement.
    pub dialect: &'static dyn Dialect,
    /// `dbtable`, as the caller wrote it.
    pub table: String,
    /// The names to insert into, as [`super::target::prepare`] gives them.
    pub names: Vec<String>,
    /// The type of each column; nothing for one that Spark cannot write.
    pub types: Vec<Option<ColumnType>>,
    /// `batchsize`.
    pub batch_size: usize,
}

/// How the server treats the session.
#[derive(Debug, Clone, Copy)]
pub struct Settings<'a> {
    /// `isolationLevel`.
    pub isolation: Isolation,
    /// The zone the [`Clock`] writes in: a region's name or an offset.
    pub zone: &'a str,
    /// `queryTimeout`: the longest one insert may take.
    pub timeout: Option<Duration>,
}

/// An open transaction, or none with [`Isolation::None`], where each insert is kept by itself.
pub struct Transaction {
    session: Box<dyn Session>,
    insert: Arc<Insert>,
    /// False from before an insert is sent until the server has taken it.
    sound: bool,
    rows: u64,
}

impl fmt::Debug for Transaction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transaction")
            .field("insert", &self.insert)
            .field("sound", &self.sound)
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl Transaction {
    /// Sets the session up and opens the transaction.
    ///
    /// # Errors
    /// [`TransactionError::Server`].
    pub async fn begin(
        mut session: Box<dyn Session>,
        insert: Arc<Insert>,
        settings: Settings<'_>,
    ) -> Result<Self, TransactionError> {
        session
            .begin(&insert, settings)
            .await
            .map_err(TransactionError::Server)?;
        Ok(Self {
            session,
            insert,
            sound: true,
            rows: 0,
        })
    }

    /// The rows the server has taken. Without a transaction they stay, whatever comes after.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Inserts `rows` rows of `columns`, which stand in the order of [`Insert::types`].
    ///
    /// # Errors
    /// [`TransactionError`]; the transaction can then only be rolled back. The same holds when the
    /// future is dropped before its end.
    pub async fn send(
        &mut self,
        columns: &[ArrayRef],
        rows: usize,
        clock: &Clock<'_>,
    ) -> Result<(), TransactionError> {
        if !self.sound {
            return Err(TransactionError::Unfinished);
        }
        self.sound = false;
        let insert = Arc::clone(&self.insert);
        let types = &insert.types;
        if columns.len() != types.len() {
            let position = columns.len().min(types.len());
            return Err(EncodeError::Mismatch { position }.into());
        }
        let most = insert
            .dialect
            .rows_per_insert(insert.batch_size, types.len());
        let mut values = Vec::with_capacity(most.min(rows) * types.len());
        let limit = self.session.max_bytes();
        let (mut held, mut bytes) = (0, 0);
        for row in 0..rows {
            let (start, mut size) = (values.len(), 0);
            for (position, (array, column)) in columns.iter().zip(types).enumerate() {
                let value = parameter(
                    array.as_ref(),
                    column.as_ref(),
                    row,
                    position,
                    clock,
                    insert.dialect.date_text(),
                )?;
                size += value.size();
                values.push(value);
            }
            // A row that does not fit starts the next insert. One over the limit goes alone.
            if held > 0 && bytes + size > limit {
                self.put(&insert, &values[..start], held).await?;
                values.drain(..start);
                (held, bytes) = (0, 0);
            }
            held += 1;
            bytes += size;
            if held == most || bytes >= limit || row + 1 == rows {
                self.put(&insert, &values, held).await?;
                values.clear();
                (held, bytes) = (0, 0);
            }
        }
        self.sound = true;
        Ok(())
    }

    /// Sends one insert.
    async fn put(
        &mut self,
        insert: &Insert,
        values: &[Parameter<'_>],
        rows: usize,
    ) -> Result<(), TransactionError> {
        self.session
            .insert(insert, values, rows)
            .await
            .map_err(TransactionError::Server)?;
        // As Spark, the rows that were sent: a trigger may keep fewer.
        self.rows += rows as u64;
        Ok(())
    }

    /// Commits, once, and gives the number of rows. A caller that stops waiting for the answer must
    /// treat the commit as unknown.
    ///
    /// # Errors
    /// [`TransactionError::Unfinished`] when an insert failed (nothing is sent),
    /// [`TransactionError::Server`] when the server says the transaction is gone, and
    /// [`TransactionError::CommitUnknown`] otherwise.
    pub async fn commit(mut self) -> Result<u64, TransactionError> {
        // The server answers a `COMMIT` of a failed transaction with success, after rolling it back.
        let result = if self.sound {
            match self.session.commit().await {
                Ok(()) => Ok(self.rows),
                Err(CommitError::RolledBack(error)) => Err(TransactionError::Server(error)),
                Err(CommitError::Unknown(error)) => Err(TransactionError::CommitUnknown(error)),
            }
        } else {
            Err(TransactionError::Unfinished)
        };
        self.session.close().await;
        result
    }

    /// Rolls back. The failure that led here matters more, so the caller only logs an error.
    ///
    /// # Errors
    /// [`TransactionError::Server`]; the server rolls back by itself when the session closes.
    pub async fn rollback(mut self) -> Result<(), TransactionError> {
        let result = self.session.rollback().await;
        self.session.close().await;
        result.map_err(TransactionError::Server)
    }
}

#[cfg(test)]
#[cfg(feature = "postgres")]
#[path = "transaction_tests.rs"]
mod tests;
