// SPDX-License-Identifier: Apache-2.0
//! The tables of a slot as streaming sources.
//!
//! [`PostgresReader`] owns the slot in the process that plans the epochs: its driver future reads the slot into
//! segments, and each [`PostgresSource`] offers one table of them. Tasks open units with [`open_unit`]: they need
//! the segment store and no connection to the server.
//!
//! * An offset is a position between two transactions. Every transaction that ends at or before it was read.
//! * A slot is confirmed only from [`StreamSource::committed`], up to the lowest position among its tables. The
//!   position with which a table starts again lets go only files, never the server's log.
//! * There is no reconnect: when the stream ends, the sources give what was read and then an error, and a new
//!   reader starts from the slot's record. The transactions are the same then, but not where the units end.
//! * An idle server moves its position too, so there can be epochs without rows.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::{FieldRef, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivPostgresCdcFailed,
    KrishivPostgresCdcGap, KrishivPostgresCdcSchemaChanged, KrishivPostgresCdcTableStopped,
};
use krishiv_memory::Reservation;
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use object_store::ObjectStore;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Mutex, watch};
use tokio::time::Instant;

use super::Lsn;
use super::client::ReplicationStream;
use super::feed::{Feed, FeedLimits, Progress, StopReason};
pub use super::log::Ended;
use super::log::{Halt, Log};
use super::partitions::Partitions;
use super::progress::{self, TableProgress};
use super::rows::{ColumnMapping, MappingError};
use super::segment::{PartFile, PartReader, SegmentError, Spool};
use super::slot::{Slot, SlotError, TableState};

type Result<T, E = KrishivError> = std::result::Result<T, E>;

const SPLIT: &str = "0";
const OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;

/// Why a table cannot be read.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SourceError {
    /// The slot's record refuses it.
    #[error(transparent)]
    Slot(#[from] SlotError),
    /// The reader started after the table's position.
    #[error("table `{table}` is at {position}, and the reader started at {start}")]
    Gap {
        /// The table.
        table: String,
        /// Its position.
        position: Lsn,
        /// Where the reader started.
        start: Lsn,
    },
    /// From `position` on the table has columns that the query does not read. [`PostgresSource::next_schema`] is
    /// the schema with them.
    #[error("table `{table}` has new columns after {position}: {columns}")]
    NewColumns {
        /// The table.
        table: String,
        /// The position up to which the query can read.
        position: Lsn,
        /// The new columns.
        columns: String,
    },
    /// From `position` on the table lacks columns that the query reads. They were dropped or renamed.
    #[error(
        "table `{table}` has no column {columns} after {position}: dropped or renamed (new columns: {new})"
    )]
    Gone {
        /// The table.
        table: String,
        /// The position up to which the query can read.
        position: Lsn,
        /// The columns.
        columns: String,
        /// The columns that the query does not read, or `none`.
        new: String,
    },
    /// From `position` on the table has a column again that the user mapped to another one.
    #[error(
        "table `{table}` has column `{column}` and also `{target}`, which it is mapped to, after {position}"
    )]
    Both {
        /// The table.
        table: String,
        /// The position up to which the query can read.
        position: Lsn,
        /// The column.
        column: String,
        /// The column it is mapped to.
        target: String,
    },
    /// The user's mapping does not fit the query.
    #[error("the column mapping of table `{table}`: {reason}")]
    Mapping {
        /// The table.
        table: String,
        /// The mapping, as JSON.
        value: String,
        /// What is wrong with it.
        #[source]
        reason: MappingError,
    },
    /// From `position` on a column has another type than the query reads.
    #[error("column `{column}` of table `{table}` is {found} after {position}, not {expected}")]
    OtherType {
        /// The table.
        table: String,
        /// The position up to which the query can read.
        position: Lsn,
        /// The column.
        column: String,
        /// The type the query reads.
        expected: String,
        /// The column's type in the table.
        found: String,
    },
    /// The table stopped.
    #[error("table `{table}` stopped after {position}")]
    Stopped {
        /// The table.
        table: String,
        /// The position up to which it can be read.
        position: Lsn,
        /// Why it stopped.
        #[source]
        reason: Option<Arc<StopReason>>,
    },
    /// The stream ended, and everything before its end was read.
    #[error(transparent)]
    Ended(Arc<Ended>),
    /// A segment file could not be read.
    #[error(transparent)]
    Segment(#[from] SegmentError),
    /// The caller's mistake.
    #[error("Postgres source: {0}")]
    Invalid(&'static str),
}

/// The error and its causes in one line.
pub(super) fn reason(error: &dyn Error) -> String {
    let mut text = error.to_string();
    let mut next = error.source();
    while let Some(cause) = next {
        let cause_text = cause.to_string();
        // Some errors print their cause themselves.
        if !text.contains(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        next = cause.source();
    }
    text
}

impl From<SourceError> for KrishivError {
    fn from(error: SourceError) -> Self {
        let changed = |table, position: Lsn, columns| {
            KrishivPostgresCdcSchemaChanged {
                table,
                position: position.to_string(),
                columns,
            }
            .into()
        };
        match error {
            SourceError::Slot(SlotError::Store(error)) => error,
            SourceError::Slot(SlotError::Gap {
                table,
                position,
                confirmed: start,
            })
            | SourceError::Gap {
                table,
                position,
                start,
            } => KrishivPostgresCdcGap {
                table,
                position: position.to_string(),
                start: start.to_string(),
            }
            .into(),
            SourceError::NewColumns {
                table,
                position,
                columns,
            } => changed(table, position, columns),
            SourceError::Gone {
                table,
                position,
                columns,
                new,
            } => {
                let columns = format!("{columns} dropped or renamed (new columns: {new})");
                changed(table, position, columns)
            }
            SourceError::Both {
                table,
                position,
                column,
                target,
            } => {
                let columns = format!("{column} is there again and is mapped to {target}");
                changed(table, position, columns)
            }
            SourceError::OtherType {
                table,
                position,
                column,
                expected,
                found,
            } => {
                let columns = format!("{column} {found} (the query reads {expected})");
                changed(table, position, columns)
            }
            SourceError::Stopped {
                table,
                position,
                reason: why,
            } => KrishivPostgresCdcTableStopped {
                table,
                position: position.to_string(),
                reason: why.map_or_else(|| "unknown".to_owned(), |why| reason(&*why)),
            }
            .into(),
            SourceError::Mapping {
                table,
                value,
                reason,
            } => KrishivInvalidFormatOptionValue {
                value: format!("'{value}'"),
                option: "\"columnMapping\"".to_owned(),
                format: "\"postgres-cdc\"".to_owned(),
                reason: format!("table `{table}`: {reason}"),
            }
            .into(),
            SourceError::Invalid(_) => InternalError {
                message: error.to_string(),
            }
            .into(),
            other => KrishivPostgresCdcFailed {
                reason: reason(&other),
            }
            .into(),
        }
    }
}

/// What a [`PostgresReader`] has done and holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderStatus {
    /// The position up to which the slot was read.
    pub read: Lsn,
    /// The position up to which the server may drop its log.
    pub confirmed: Lsn,
    /// How long ago that position last moved; since the reader's start when it has not moved.
    pub confirmed_age: Duration,
    /// The segments that a table still needs.
    pub segments: usize,
    /// The size of the files in the spool.
    pub spool_bytes: u64,
    /// Why files that no table needs could not be deleted. They are tried again after the next commit.
    pub delete_error: Option<String>,
    /// Why the stream ended.
    pub ended: Option<String>,
}

#[derive(Debug)]
struct Owned {
    slot: Slot,
    /// Files that no table needs and that are not deleted yet.
    doomed: Vec<PartFile>,
    /// The size of all files deleted so far.
    freed: u64,
    /// When the confirmed position last moved.
    moved: Instant,
    delete_error: Option<String>,
}

#[derive(Debug)]
struct Shared {
    log: Arc<Log>,
    owned: Mutex<Owned>,
    progress: watch::Sender<Progress>,
    spool: Spool,
    /// The server's flushed position when the reader started.
    flushed: Lsn,
    tables: BTreeMap<u32, String>,
}

impl Shared {
    fn name(&self, table: u32) -> Result<&str, SourceError> {
        let name = self.tables.get(&table).map(String::as_str);
        name.ok_or(SourceError::Invalid("the reader does not have this table"))
    }

    /// The table goes on from `position`, where the query's log says it was. Only its first position is looked at.
    ///
    /// It also deletes what no table needs. After a restart the feed reads again what the tables have already
    /// committed; nothing is committed for those segments, so without this they would fill the spool for good.
    async fn resume(&self, table: u32, position: Lsn) -> Result<(), SourceError> {
        let mut owned = self.owned.lock().await;
        if self.log.is_new(table) {
            self.check(&owned, table, position)?;
            self.log.passed(table, position);
        }
        self.let_go(&mut owned).await;
        Ok(())
    }

    fn check(&self, owned: &Owned, table: u32, position: Lsn) -> Result<(), SourceError> {
        let written = self.flushed.max(self.log.end());
        let name = self.name(table)?;
        Ok(owned.slot.check_resume(name, position, written)?)
    }

    /// The table's rows up to `position` are durable in the sink.
    async fn committed(&self, table: u32, position: Lsn) -> Result<(), SourceError> {
        let mut owned = self.owned.lock().await;
        self.check(&owned, table, position)?;
        owned.slot.report(self.name(table)?, position)?;
        if let Some(confirmed) = owned.slot.advance().await? {
            let moved = self.progress.send_if_modified(|p| {
                let moves = confirmed > p.confirmed;
                p.confirmed = p.confirmed.max(confirmed);
                moves
            });
            if moved {
                owned.moved = Instant::now();
            }
        }
        self.log.passed(table, position);
        self.let_go(&mut owned).await;
        Ok(())
    }

    /// Waits until the log has everything up to `to`, the end of an epoch. After a restart an epoch to replay may
    /// not have come from the server yet, and it may be more than the spool's limit leaves room for.
    async fn reach(&self, table: u32, to: Lsn) -> Result<(), Reach> {
        if to > self.log.end() && self.log.ended().is_none() {
            // The feed must not read without end for a position the server never had.
            self.check(&*self.owned.lock().await, table, to)
                .map_err(Reach::Refused)?;
            self.progress.send_if_modified(|p| {
                let grows = to > p.wanted;
                p.wanted = p.wanted.max(to);
                grows
            });
        }
        self.log.covers(to).await.map_err(Reach::Halted)
    }

    /// Deletes the files that no table needs. A failure costs only space, so it is kept for the status.
    async fn let_go(&self, owned: &mut Owned) {
        // They are in `doomed` before the wait: a dropped call loses none.
        owned.doomed.extend(self.log.release());
        if owned.doomed.is_empty() {
            return;
        }
        match self.spool.remove(&owned.doomed).await {
            Ok(()) => {
                owned.freed += owned.doomed.drain(..).map(|file| file.size).sum::<u64>();
                owned.delete_error = None;
                self.progress.send_modify(|p| p.freed = owned.freed);
            }
            Err(error) => owned.delete_error = Some(reason(&error)),
        }
    }

    fn error(&self, table: u32, query: &SchemaRef, position: Lsn, halt: Halt) -> SourceError {
        let table = match self.name(table) {
            Ok(name) => name.to_owned(),
            Err(error) => return error,
        };
        match halt {
            Halt::Gap { from } => SourceError::Gap {
                table,
                position,
                start: from,
            },
            Halt::NewColumns(schema) => {
                let new = schema.fields().iter();
                let new = new.filter(|f| query.field_with_name(f.name()).is_err());
                SourceError::NewColumns {
                    table,
                    position,
                    columns: list(new),
                }
            }
            Halt::Gone { columns, new } => SourceError::Gone {
                table,
                position,
                columns: columns.join(", "),
                new: if new.is_empty() {
                    "none".to_owned()
                } else {
                    list(&new)
                },
            },
            Halt::Both { column, target } => SourceError::Both {
                table,
                position,
                column,
                target,
            },
            Halt::OtherType {
                column,
                file,
                query,
            } => SourceError::OtherType {
                table,
                position,
                column,
                expected: query,
                found: file,
            },
            Halt::Stopped { at, reason } => SourceError::Stopped {
                table,
                position: at,
                reason,
            },
            Halt::Ended(why) => SourceError::Ended(why),
        }
    }
}

/// Columns with their types.
fn list<'a>(columns: impl IntoIterator<Item = &'a FieldRef>) -> String {
    let columns = columns.into_iter();
    let columns = columns.map(|f| format!("{} {}", f.name(), f.data_type()));
    columns.collect::<Vec<_>>().join(", ")
}

/// Why the log does not get to the end of an epoch.
enum Reach {
    /// The slot or the server does not have that position.
    Refused(SourceError),
    Halted(Halt),
}

/// Records the end of the stream when the driver goes away.
struct Running(Arc<Log>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.finish(Ended::Dropped);
    }
}

/// Reads one slot for its tables. Cloning it gives the same reader.
#[derive(Debug, Clone)]
pub struct PostgresReader(Arc<Shared>);

impl PostgresReader {
    /// A reader and its driver, which reads the slot while it is polled. Dropping the driver closes the connection.
    ///
    /// `stream` must have been started at the confirmed position of the slot's record. `flushed` is the server's
    /// flushed position at the start, and `tables` has the tables to read by their number in the server, with
    /// their names in the slot's record. A table that is attached in the record and not read holds the slot.
    pub fn new<S>(
        slot: Slot,
        stream: ReplicationStream<S>,
        flushed: Lsn,
        tables: BTreeMap<u32, String>,
        limits: FeedLimits,
        spool: Spool,
        memory: Reservation,
    ) -> (Self, impl Future<Output = ()> + use<S>)
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let from = slot.record().confirmed;
        let numbers = tables.keys().copied().collect::<BTreeSet<_>>();
        let log = Arc::new(Log::new(from, numbers.iter().copied()));
        let (progress, receiver) = watch::channel(Progress {
            confirmed: from,
            freed: 0,
            wanted: from,
            stopped: Arc::default(),
        });
        let mut feed = Feed::new(
            stream,
            from,
            numbers,
            limits,
            spool.clone(),
            memory,
            receiver,
        );
        let running = Running(Arc::clone(&log));
        let driver = async move {
            let Running(log) = &running;
            let why = loop {
                match feed.next().await {
                    Ok(Some(delivery)) => log.push(delivery),
                    Ok(None) => break Ended::Server,
                    Err(error) => break Ended::Feed(error),
                }
            };
            log.finish(why);
        };
        let shared = Shared {
            log,
            owned: Mutex::new(Owned {
                slot,
                doomed: Vec::new(),
                freed: 0,
                moved: Instant::now(),
                delete_error: None,
            }),
            progress,
            spool,
            flushed,
            tables,
        };
        (Self(Arc::new(shared)), driver)
    }

    /// The source of a table. `schema` is that of the rows the query reads,
    /// [`TableSchema::rows`](super::rows::TableSchema::rows) of the copy or [`PostgresSource::next_schema`].
    ///
    /// # Errors
    /// The reader does not have the table, or it is not attached to the slot.
    pub async fn source(
        &self,
        id: SourceId,
        table: u32,
        schema: SchemaRef,
    ) -> Result<PostgresSource, SourceError> {
        let name = self.0.name(table)?;
        let owned = self.0.owned.lock().await;
        let Some(&TableState::Attached { start }) = owned.slot.record().tables.get(name) else {
            return Err(SourceError::Invalid(
                "the table is not attached to the slot",
            ));
        };
        Ok(PostgresSource {
            shared: Arc::clone(&self.0),
            id,
            table,
            start,
            schema,
            mapping: ColumnMapping::default(),
        })
    }

    /// Reads a table no more: it does not hold files any longer. Its last durable position still holds the slot,
    /// until the table is detached.
    ///
    /// # Errors
    /// The reader does not have the table, it is not attached, or the record could not be written.
    pub async fn stop(&self, table: u32) -> Result<(), SourceError> {
        let name = self.0.name(table)?;
        let mut owned = self.0.owned.lock().await;
        owned.slot.stop(name).await?;
        self.0.log.leave(table);
        // The feed stops writing its changes: they must not fill the spool.
        self.0.progress.send_modify(|p| {
            Arc::make_mut(&mut p.stopped).insert(table);
        });
        self.0.let_go(&mut owned).await;
        Ok(())
    }

    /// Holds the log for the first copy of `table`, or for a new copy of it: the first step of [`super::copy`], before
    /// the table is added to the publication. The running stream does not have the table; a reader started after
    /// [`Self::attach`] does.
    ///
    /// # Errors
    /// The table is attached (stop it first), or the record could not be written.
    pub async fn join(&self, table: &str) -> Result<(), SourceError> {
        Ok(self.0.owned.lock().await.slot.join(table).await?)
    }

    /// Records the position of the copy's snapshot.
    ///
    /// # Errors
    /// The table is not joining, the log after `point` may be gone, or the record could not be written.
    pub async fn copy_from(&self, table: &str, point: Lsn) -> Result<(), SourceError> {
        let mut owned = self.0.owned.lock().await;
        Ok(owned.slot.copy_from(table, point).await?)
    }

    /// Records the partitions that the target of `table` has right ([`Slot::keep_partitions`]).
    ///
    /// # Errors
    /// The table has no copy, or the record could not be written.
    pub async fn keep_partitions(
        &self,
        table: &str,
        partitions: Partitions,
    ) -> Result<(), SourceError> {
        let mut owned = self.0.owned.lock().await;
        Ok(owned.slot.keep_partitions(table, partitions).await?)
    }

    /// The partitions that the target of `table` has right, for [`compare`](super::partitions::compare). `None` for a
    /// table that is not partitioned, or that is being copied.
    pub async fn partitions(&self, table: &str) -> Option<Partitions> {
        let owned = self.0.owned.lock().await;
        owned.slot.record().partitions.get(table).cloned()
    }

    /// Ends the first copy of `table`, once the target's commit of it is durable.
    ///
    /// # Errors
    /// The table has no copy, or the record could not be written.
    pub async fn attach(&self, table: &str) -> Result<(), SourceError> {
        Ok(self.0.owned.lock().await.slot.attach(table).await?)
    }

    /// Where each table of the slot stands, also those that this reader does not follow. `flushed` is the server's
    /// position now ([`Identity::flushed`](super::server::Identity::flushed)).
    pub async fn tables(&self, flushed: Lsn) -> Vec<TableProgress> {
        progress::tables(&self.0.owned.lock().await.slot, flushed)
    }

    /// What the reader has done and holds.
    pub async fn status(&self) -> ReaderStatus {
        let owned = self.0.owned.lock().await;
        let (segments, held) = self.0.log.size();
        let doomed: u64 = owned.doomed.iter().map(|file| file.size).sum();
        ReaderStatus {
            read: self.0.log.end(),
            confirmed: self.0.progress.borrow().confirmed,
            confirmed_age: owned.moved.elapsed(),
            segments,
            spool_bytes: held + doomed,
            delete_error: owned.delete_error.clone(),
            ended: self.0.log.ended().map(|why| reason(&*why)),
        }
    }
}

/// One table of a [`PostgresReader`].
#[derive(Debug)]
pub struct PostgresSource {
    shared: Arc<Shared>,
    id: SourceId,
    table: u32,
    /// Where the table's copy ends.
    start: Lsn,
    schema: SchemaRef,
    mapping: ColumnMapping,
}

impl PostgresSource {
    /// Says what became of columns that the table does not have any more: the column that now holds the values, or
    /// `None` for a dropped one, which is NULL. As with a new schema, a query takes a new mapping only after its last
    /// epoch is committed.
    ///
    /// # Errors
    /// The mapping does not fit the source's schema ([`ColumnMapping::new`]).
    pub fn with_columns(
        mut self,
        columns: BTreeMap<String, Option<String>>,
    ) -> Result<Self, SourceError> {
        let value = serde_json::to_string(&columns).unwrap_or_default();
        match ColumnMapping::new(columns, &self.schema) {
            Ok(mapping) => self.mapping = mapping,
            Err(reason) => {
                return Err(SourceError::Mapping {
                    table: self.shared.name(self.table)?.to_owned(),
                    value,
                    reason,
                });
            }
        }
        Ok(self)
    }

    /// The schema to read with from `offset` on: with the new columns if that is why the query stopped there, and
    /// the present one otherwise.
    ///
    /// # Errors
    /// The offset is not one of this source.
    pub fn next_schema(&self, offset: &SourceOffset) -> Result<SchemaRef> {
        let position = decode(offset)?;
        let latest = self.shared.log.latest(
            self.table,
            &self.schema,
            &self.mapping,
            position,
            &ReadLimit::All,
        );
        Ok(match latest {
            Err(Halt::NewColumns(schema)) => schema,
            _ => self.schema(),
        })
    }

    fn error(&self, position: Lsn, halt: Halt) -> SourceError {
        self.shared.error(self.table, &self.schema, position, halt)
    }

    async fn latest(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
        limit: &ReadLimit,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let mut ends = BTreeMap::new();
        for (split, offset) in start {
            check_split(split)?;
            let from = decode(offset)?;
            self.shared.resume(self.table, from).await?;
            let end = self
                .shared
                .log
                .latest(self.table, &self.schema, &self.mapping, from, limit)
                .map_err(|halt| self.error(from, halt))?;
            ends.insert(split.clone(), encode(end));
        }
        Ok(ends)
    }

    async fn units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> Result<Vec<ReadUnit>> {
        check_split(&split)?;
        let from = decode(&from)?;
        let to = to.ok_or(SourceError::Invalid("it has no unbounded read"))?;
        let to = decode(&to)?;
        self.shared.resume(self.table, from).await?;
        let reached = self.shared.reach(self.table, to).await;
        reached.map_err(|error| match error {
            Reach::Refused(error) => error,
            Reach::Halted(halt) => self.error(from, halt),
        })?;
        let files = self
            .shared
            .log
            .files(self.table, &self.schema, &self.mapping, from, to);
        let files = files.map_err(|halt| self.error(from, halt))?;
        files
            .into_iter()
            .zip(0_u32..)
            .map(|(file, index)| {
                let unit = Unit {
                    from: from.max(file.from),
                    to: to.min(file.to),
                    file,
                    mapping: self.mapping.clone(),
                };
                let descriptor = serde_json::to_vec(&unit)
                    .map_err(|_| SourceError::Invalid("a unit could not be written"))?;
                Ok(ReadUnit {
                    split: split.clone(),
                    index,
                    version: UNIT_VERSION,
                    descriptor: descriptor.into(),
                })
            })
            .collect()
    }
}

/// The transactions of one file that end after `from` and not after `to`.
#[derive(Debug, Serialize, Deserialize)]
struct Unit {
    from: Lsn,
    to: Lsn,
    file: PartFile,
    #[serde(default, skip_serializing_if = "ColumnMapping::is_empty")]
    mapping: ColumnMapping,
}

fn check_split(split: &SplitId) -> Result<(), SourceError> {
    if *split == SplitId::new(SPLIT) {
        return Ok(());
    }
    Err(SourceError::Invalid("it has one split, `0`"))
}

fn encode(position: Lsn) -> SourceOffset {
    SourceOffset::new(OFFSET_VERSION, &position.0.to_le_bytes())
}

fn decode(offset: &SourceOffset) -> Result<Lsn, SourceError> {
    let bytes: &[u8] = &offset.bytes;
    <[u8; 8]>::try_from(bytes)
        .ok()
        .filter(|_| offset.version == OFFSET_VERSION)
        .map(|bytes| Lsn(u64::from_le_bytes(bytes)))
        .ok_or(SourceError::Invalid("this is not one of its offsets"))
}

/// The reader of a unit of [`StreamSource::read_units`]. `store` is that of the reader's [`Spool`] and `schema` the
/// source's schema; both can be on another machine.
///
/// # Errors
/// The unit is not one of a Postgres source.
pub fn open_unit(
    store: Arc<dyn ObjectStore>,
    schema: SchemaRef,
    unit: &ReadUnit,
) -> Result<Box<dyn SplitReader>> {
    let Some(Unit {
        from,
        to,
        file,
        mapping,
    }) = (unit.version == UNIT_VERSION)
        .then(|| serde_json::from_slice(&unit.descriptor).ok())
        .flatten()
    else {
        return Err(SourceError::Invalid("this is not one of its read units").into());
    };
    let rows = PartReader::new(store, file, schema).map_err(SourceError::from)?;
    Ok(Box::new(UnitReader {
        rows: rows.mapped(mapping).between(from, to),
        position: from,
        to,
    }))
}

struct UnitReader {
    rows: PartReader,
    /// The start until all rows were returned: a batch can end inside a transaction.
    position: Lsn,
    to: Lsn,
}

impl SplitReader for UnitReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        async {
            Ok(match self.rows.next().await.map_err(SourceError::from)? {
                Some(rows) => SplitEvent::Data(Batch::new(rows)),
                None => {
                    self.position = self.to;
                    SplitEvent::End
                }
            })
        }
        .boxed()
    }

    fn position(&self) -> SourceOffset {
        encode(self.position)
    }
}

impl fmt::Debug for UnitReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnitReader")
            .field("position", &self.position)
            .field("to", &self.to)
            .finish_non_exhaustive()
    }
}

impl StreamSource for PostgresSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        ready(Ok(vec![SplitId::new(SPLIT)])).boxed()
    }

    fn initial_offset(
        &self,
        split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        let start = check_split(&split).map(|()| encode(self.start));
        ready(start.map_err(KrishivError::from)).boxed()
    }

    /// Never waits for the server.
    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        self.latest(start, limit).boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        self.units(split, from, to).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        ready(open_unit(self.shared.spool.store(), self.schema(), &unit)).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(SourceError::Invalid("it does not run in the continuous profile").into())
    }

    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        async move {
            for (split, offset) in offsets {
                check_split(split)?;
                self.shared.committed(self.table, decode(offset)?).await?;
            }
            Ok(())
        }
        .boxed()
    }

    /// The server drops its log up to the confirmed position.
    fn committed_is_destructive(&self) -> bool {
        true
    }
}

#[cfg(test)]
#[path = "source_tests.rs"]
mod tests;
