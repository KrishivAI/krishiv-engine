// SPDX-License-Identifier: Apache-2.0
//! One partition's session and transaction together: its futures drive the connection themselves and
//! borrow nothing outside it, so an engine can hold a partition between batches.

use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::ArrayRef;
use tokio_postgres::Client;

use super::transaction::{Insert, Settings, Transaction, TransactionError};
use crate::clock::Clock;

/// How long a goodbye to the server may take. The server ends the session without it too.
const GOODBYE: Duration = Duration::from_secs(1);

/// The driver's half of a session that moves its bytes.
#[derive(Debug)]
struct Link<C> {
    /// `None` once it has ended.
    connection: Option<C>,
}

impl<C, E> Link<C>
where
    C: Future<Output = Result<(), E>> + Unpin,
{
    /// Runs `work` while moving the session's bytes. A connection that ends is dropped at once: it
    /// holds the channels `work` waits on, and only dropping it fails them with "connection
    /// closed".
    async fn drive<T>(&mut self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        poll_fn(|cx| {
            // The connection goes first: `work` wakes it when it queues a request.
            if let Some(connection) = &mut self.connection
                && Pin::new(connection).poll(cx).is_ready()
            {
                self.connection = None;
            }
            work.as_mut().poll(cx)
        })
        .await
    }

    /// Lets the driver say goodbye after its client was dropped. Nothing depends on it.
    async fn close(mut self) {
        if let Some(connection) = &mut self.connection {
            let _ = tokio::time::timeout(GOODBYE, connection).await;
        }
    }
}

/// The rows of one partition on their way to the server. Dropping it closes the connection, and the
/// server then rolls back whatever was not committed.
#[derive(Debug)]
pub struct Partition<C> {
    link: Link<C>,
    transaction: Transaction,
}

impl<C, E> Partition<C>
where
    C: Future<Output = Result<(), E>> + Unpin,
{
    /// Opens the transaction on a new session, given as its client and its connection.
    ///
    /// # Errors
    /// [`TransactionError::Server`].
    pub async fn open(
        client: Client,
        connection: C,
        insert: Arc<Insert>,
        settings: Settings<'_>,
    ) -> Result<Self, TransactionError> {
        let mut link = Link {
            connection: Some(connection),
        };
        let transaction = link
            .drive(Transaction::begin(client, insert, settings))
            .await?;
        Ok(Self { link, transaction })
    }

    /// The rows the server has taken so far. See [`Transaction::rows`].
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.transaction.rows()
    }

    /// Inserts `rows` rows of `columns`. See [`Transaction::send`].
    ///
    /// # Errors
    /// [`TransactionError`]; the partition can then only be [abandoned](Self::abandon).
    pub async fn send(
        &mut self,
        columns: &[ArrayRef],
        rows: usize,
        clock: &Clock<'_>,
    ) -> Result<(), TransactionError> {
        self.link
            .drive(self.transaction.send(columns, rows, clock))
            .await
    }

    /// Commits, once, and closes the session. See [`Transaction::commit`].
    ///
    /// # Errors
    /// As [`Transaction::commit`]. A failure to close after the commit is not one.
    pub async fn commit(mut self) -> Result<u64, TransactionError> {
        let result = self.link.drive(self.transaction.commit()).await;
        self.link.close().await;
        result
    }

    /// Rolls back and closes the session.
    ///
    /// # Errors
    /// [`TransactionError::Server`], for a log only: the server rolls back when the session ends.
    pub async fn abandon(mut self) -> Result<(), TransactionError> {
        let result = self.link.drive(self.transaction.rollback()).await;
        self.link.close().await;
        result
    }
}

#[cfg(test)]
#[path = "partition_tests.rs"]
mod tests;
