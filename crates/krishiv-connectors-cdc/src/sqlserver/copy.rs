// SPDX-License-Identifier: Apache-2.0
//! The first copy of a table: its rows as inserts, all of them one commit at a position the stream goes on from.
//!
//! No lock is taken. The position is read first and the rows after it, in one `SNAPSHOT` transaction: a change
//! between the two is in the copy and comes again in the stream, which a table with a key takes without harm.

use std::fmt;
use std::sync::Arc;

use arrow_schema::{FieldRef, SchemaRef};
use krishiv_common::error::KrishivError;
use krishiv_types::batch::Batch;
use krishiv_types::stream::SourceOffset;

use super::checks::{self, ServerError, TableName};
use super::columns::{self, Column, Kind};
use super::feed::{Feed, Sender};
use super::position::{CommitLsn, Position};
use super::query::{self, Connect, QueryError, Session};
use super::rows::{self, Batches, Place};
use super::source::{SourceError, newest};

const BEGIN: &str = "SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION";

/// A copy that is being read. One that broke off is thrown away: another starts from the beginning.
pub struct TableCopy {
    position: Position,
    schema: SchemaRef,
    feed: Feed,
}

impl fmt::Debug for TableCopy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableCopy")
            .field("position", &self.position)
            .finish_non_exhaustive()
    }
}

impl TableCopy {
    /// Starts to copy `table`.
    ///
    /// # Errors
    /// The database does not allow `SNAPSHOT` transactions, the table has no key or no capture instance, a column
    /// has a type that cannot be read, or a query failed.
    pub async fn start(connect: &dyn Connect, table: &TableName) -> Result<Self, SourceError> {
        let mut session = connect.connect().await?;
        checks::check_snapshot(session.as_mut()).await?;
        let (instance, columns) = newest(session.as_mut(), table).await?;
        if !columns.iter().any(|column| column.key) {
            return Err(ServerError::NoKey(table.clone()).into());
        }
        let fork = checks::fork(session.as_mut()).await?;
        session.run(BEGIN).await?;
        let last = checks::last_commit(session.as_mut()).await?;
        let lsn = last.max(instance.start.prev());
        let fields: Vec<FieldRef> = columns.iter().filter_map(Column::field).collect();
        let schema = rows::schema(&fields);
        let sql = copy_sql(table, &columns);
        let batches = Batches::new(
            Arc::clone(&schema),
            &columns,
            (0..columns.len()).map(Some).collect(),
        )
        .map_err(SourceError::Rows)?;
        Ok(Self {
            position: Position { lsn, fork },
            schema,
            feed: Feed::start(|to| read(session, sql, columns, batches, lsn, to)),
        })
    }

    /// The columns of the rows: those that a source of this table reads.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Where the stream goes on. It counts only after [`next`](Self::next) gave `None`.
    #[must_use]
    pub fn position(&self) -> SourceOffset {
        self.position.encode()
    }

    /// The next rows, or `None` after the last.
    ///
    /// # Errors
    /// The query failed, or a value cannot be read.
    pub async fn next(&mut self) -> Result<Option<Batch>, KrishivError> {
        Ok(self.feed.next().await?.map(Batch::new))
    }
}

fn copy_sql(table: &TableName, columns: &[Column]) -> String {
    format!(
        "SELECT {}{} FROM {} t",
        rows::utc("SYSDATETIME()"),
        columns::select_list("t", columns),
        table.quoted()
    )
}

async fn read(
    mut session: Box<dyn Session>,
    sql: String,
    columns: Vec<Column>,
    mut batches: Batches,
    commit: CommitLsn,
    to: Sender,
) -> Result<(), SourceError> {
    let mut answer = session.query(&sql, &[]).await?;
    let mut cells = Vec::with_capacity(columns.len());
    while let Some(row) = query::next(&mut answer).await? {
        let time = columns::read(&row, 0, Kind::DateTime(None))?;
        let columns::Cell::Micros(time) = time else {
            return Err(QueryError::Answer("the server gave no time").into());
        };
        cells.clear();
        for (at, column) in columns.iter().enumerate() {
            cells.push(columns::read(&row, at + 1, column.kind)?);
        }
        let place = Place {
            commit,
            change: &[],
            time,
        };
        batches
            .add("insert", &cells, place, |_| false)
            .map_err(SourceError::Rows)?;
        if batches.full() && !to.send(batches.take().map_err(SourceError::Rows)?).await {
            return Ok(());
        }
    }
    to.send(batches.take().map_err(SourceError::Rows)?).await;
    Ok(())
}

#[cfg(test)]
#[path = "copy_tests.rs"]
mod tests;
