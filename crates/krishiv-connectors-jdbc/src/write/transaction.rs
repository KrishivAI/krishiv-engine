// SPDX-License-Identifier: Apache-2.0
//! The rows of one partition, in one transaction (design 0.4 jdbc §2; Spark's `savePartition`).
//!
//! Every future here makes progress only while the session's connection is polled, which the caller
//! does. Nothing is retried: the caller rolls back, or closes the session, when a call fails.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::ArrayRef;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Statement};

use super::commit::{CommitResult, judge};
use super::encode::{EncodeError, Parameter, declared, parameter};
use super::options::Isolation;
use crate::clock::Clock;
use crate::connect::server_message;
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
    #[error("{}", server_message(.0))]
    Server(#[source] tokio_postgres::Error),
    /// An earlier insert failed or was given up, so there is nothing to commit.
    #[error("an insert of this transaction did not finish")]
    Unfinished,
    /// `COMMIT` gave no clear answer: the rows may be there. It must not be tried again.
    #[error("the state of the commit is unknown: {}", server_message(.0))]
    CommitUnknown(#[source] tokio_postgres::Error),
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
#[derive(Debug)]
pub struct Transaction {
    client: Client,
    insert: Arc<Insert>,
    declared: Vec<Type>,
    /// The last statement and its number of rows. Most inserts have the same number.
    statement: Option<(usize, Statement)>,
    transactional: bool,
    limited: bool,
    /// False from before an insert is sent until the server has taken it.
    sound: bool,
    rows: u64,
}

/// The zone as the server reads it. It takes `+05:30` for a POSIX offset, which counts the other way,
/// so an offset is spelled out in full.
fn server_zone(zone: &str) -> String {
    let offset = ["UTC", "GMT", "UT"]
        .iter()
        .find_map(|prefix| zone.strip_prefix(prefix))
        .unwrap_or(zone);
    let (sign, inverse, digits) = match (offset.strip_prefix('+'), offset.strip_prefix('-')) {
        (Some(digits), _) => ('+', '-', digits),
        (_, Some(digits)) => ('-', '+', digits),
        _ if zone == "Z" => return "UTC".to_owned(),
        _ => return zone.to_owned(),
    };
    let plain: String = digits.chars().filter(|c| *c != ':').collect();
    if plain.is_empty() || plain.len() > 6 || !plain.bytes().all(|b| b.is_ascii_digit()) {
        return zone.to_owned();
    }
    // `5` is `05`; an odd number of digits happens only there.
    let plain = if plain.len() % 2 == 1 {
        format!("0{plain}")
    } else {
        plain
    };
    let mut parts = plain.as_bytes().chunks(2).map(String::from_utf8_lossy);
    let mut part = || parts.next().unwrap_or_else(|| "00".into());
    let time = format!("{}:{}:{}", part(), part(), part());
    format!("<{sign}{time}>{inverse}{time}")
}

/// Whether a value is sent as a local time that the server reads in the session's zone.
fn needs_zone(column: &ColumnType) -> bool {
    match column {
        ColumnType::Array(element) => {
            matches!(
                **element,
                ColumnType::Timestamp | ColumnType::TimestampNanos(_)
            ) || needs_zone(element)
        }
        _ => false,
    }
}

pub(super) async fn set(
    client: &Client,
    name: &str,
    value: &str,
) -> Result<(), tokio_postgres::Error> {
    let text = "SELECT set_config($1, $2, false)";
    let statement = client
        .prepare_typed(text, &[Type::TEXT, Type::TEXT])
        .await?;
    client.execute(&statement, &[&name, &value]).await?;
    Ok(())
}

impl Transaction {
    /// Sets the session up and opens the transaction.
    ///
    /// # Errors
    /// [`TransactionError::Server`]. A zone the server does not know is an error only when a column
    /// needs it.
    pub async fn begin(
        client: Client,
        insert: Arc<Insert>,
        settings: Settings<'_>,
    ) -> Result<Self, TransactionError> {
        let zone = server_zone(settings.zone);
        if let Err(error) = set(&client, "TimeZone", &zone).await {
            let needed = insert.types.iter().flatten().any(needs_zone);
            if needed || error.as_db_error().is_none() {
                return Err(TransactionError::Server(error));
            }
        }
        if let Some(timeout) = settings.timeout {
            let limit = format!("{}ms", timeout.as_millis());
            set(&client, "statement_timeout", &limit)
                .await
                .map_err(TransactionError::Server)?;
        }
        let begin = settings.isolation.begin_text();
        if let Some(begin) = begin {
            client
                .batch_execute(begin)
                .await
                .map_err(TransactionError::Server)?;
        }
        Ok(Self {
            client,
            declared: insert.types.iter().map(|t| declared(t.as_ref())).collect(),
            insert,
            statement: None,
            transactional: begin.is_some(),
            limited: settings.timeout.is_some(),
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
        let (mut held, mut bytes) = (0, 0);
        for row in 0..rows {
            for (position, (array, column)) in columns.iter().zip(types).enumerate() {
                let value = parameter(array.as_ref(), column.as_ref(), row, position, clock)?;
                bytes += value.size();
                values.push(value);
            }
            held += 1;
            if held == most || bytes >= MAX_INSERT_BYTES || row + 1 == rows {
                self.flush(&values, held).await?;
                values.clear();
                (held, bytes) = (0, 0);
            }
        }
        self.sound = true;
        Ok(())
    }

    async fn flush(
        &mut self,
        values: &[Parameter<'_>],
        rows: usize,
    ) -> Result<(), TransactionError> {
        let statement = match &self.statement {
            Some((held, statement)) if *held == rows => statement.clone(),
            _ => {
                let Insert {
                    dialect,
                    table,
                    names,
                    ..
                } = &*self.insert;
                let text = dialect.insert_text(table, names, rows);
                let types = vec![self.declared.as_slice(); rows].concat();
                let statement = self
                    .client
                    .prepare_typed(&text, &types)
                    .await
                    .map_err(TransactionError::Server)?;
                self.statement = Some((rows, statement.clone()));
                statement
            }
        };
        self.client
            .execute_raw(&statement, values.iter())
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
    pub async fn commit(self) -> Result<u64, TransactionError> {
        // The server answers a `COMMIT` of a failed transaction with success, after rolling it back.
        if !self.sound {
            return Err(TransactionError::Unfinished);
        }
        if !self.transactional {
            return Ok(self.rows);
        }
        if self.limited {
            // `queryTimeout` is for the inserts; the commit may check deferred constraints.
            self.client
                .batch_execute("RESET statement_timeout")
                .await
                .map_err(TransactionError::Server)?;
        }
        match self.client.batch_execute("COMMIT").await {
            Ok(()) => Ok(self.rows),
            Err(error) => {
                let state = error.code().map(tokio_postgres::error::SqlState::code);
                Err(match judge(state) {
                    CommitResult::RolledBack => TransactionError::Server(error),
                    CommitResult::Unknown => TransactionError::CommitUnknown(error),
                })
            }
        }
    }

    /// Rolls back. The failure that led here matters more, so the caller only logs an error.
    ///
    /// # Errors
    /// [`TransactionError::Server`]; the server rolls back by itself when the session closes.
    pub async fn rollback(self) -> Result<(), TransactionError> {
        if !self.transactional {
            return Ok(());
        }
        self.client
            .batch_execute("ROLLBACK")
            .await
            .map_err(TransactionError::Server)
    }
}

#[cfg(test)]
#[path = "transaction_tests.rs"]
mod tests;
