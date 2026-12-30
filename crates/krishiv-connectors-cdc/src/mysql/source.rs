// SPDX-License-Identifier: Apache-2.0
//! The tables of a MySQL server as streaming sources.
//!
//! [`MysqlReader`] owns the connection to the server's binary log in the process that plans the epochs: its driver
//! future reads the log into segments, and each [`MysqlSource`] offers one table of them. Tasks open units with
//! [`open_unit`]: they need the segment store and no connection to the server.
//!
//! * An offset is a position between two transactions. Every transaction that ends at or before it was read.
//! * The server never learns how far the tables are. It deletes its log by its own settings, so a table that is away
//!   for too long finds a gap and needs a new copy ([`super::checks`] warns before).
//! * There is no reconnect: when the stream ends, the sources give what was read and then an error, and a new
//!   reader starts from the lowest position of the tables. The transactions are the same then, but not where the units
//!   end.
//! * An idle server moves its position too, so there can be epochs without rows.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::sync::Arc;

use arrow_schema::{FieldRef, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivMysqlCdcFailed,
    KrishivMysqlCdcGap, KrishivMysqlCdcSchemaChanged, KrishivMysqlCdcTableStopped,
};
use krishiv_connector_sdk::SpoolStore;
use krishiv_memory::Reservation;
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Mutex, watch};

use super::client::BinlogStream;
use super::feed::{Feed, FeedLimits, Progress, Start, StopReason, Watched};
pub use super::log::Ended;
use super::log::{Halt, Log};
use super::position::{Place, shown};
use super::record::{Record, RecordError, TableName, TableState};
use super::rows::{ColumnMapping, MappingError};
use super::segment::{PartFile, PartReader, SegmentError, Spool};
use crate::spool::Lsn;

type Result<T, E = KrishivError> = std::result::Result<T, E>;

const SPLIT: &str = "0";
const OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;

/// Why a table cannot be read.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SourceError {
    /// The reader's record refuses it.
    #[error(transparent)]
    Record(#[from] RecordError),
    /// The reader started after the table's position.
    #[error("table `{table}` is at {}, and the reader started at {}", shown(*position), shown(*start))]
    Gap {
        /// The table.
        table: String,
        /// Its position.
        position: Lsn,
        /// Where the reader started.
        start: Lsn,
    },
    /// From `position` on the table has columns that the query does not read. [`MysqlSource::next_schema`] is
    /// the schema with them.
    #[error("table `{table}` has new columns after {}: {columns}", shown(*position))]
    NewColumns {
        /// The table.
        table: String,
        /// The position up to which the query can read.
        position: Lsn,
        /// The new columns.
        columns: String,
    },
    /// From `position` on the table lacks columns that the query reads. They were dropped or renamed.
    #[error("table `{table}` has no column {columns} after {}: dropped or renamed (new columns: {new})", shown(*position))]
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
    #[error("table `{table}` has column `{column}` and also `{target}`, which it is mapped to, after {}", shown(*position))]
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
    #[error("column `{column}` of table `{table}` is {found} after {}, not {expected}", shown(*position))]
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
    #[error("table `{table}` stopped after {}", shown(*position))]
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
    #[error("MySQL source: {0}")]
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
            KrishivMysqlCdcSchemaChanged {
                table,
                position: shown(position),
                columns,
            }
            .into()
        };
        match error {
            SourceError::Record(RecordError::Store(error)) => error,
            SourceError::Record(RecordError::Gap {
                table,
                position,
                first: start,
            })
            | SourceError::Gap {
                table,
                position,
                start,
            } => KrishivMysqlCdcGap {
                table,
                position: shown(position),
                start: shown(start),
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
            } => KrishivMysqlCdcTableStopped {
                table,
                position: shown(position),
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
                format: "\"mysql-cdc\"".to_owned(),
                reason: format!("table `{table}`: {reason}"),
            }
            .into(),
            SourceError::Invalid(_) => InternalError {
                message: error.to_string(),
            }
            .into(),
            other => KrishivMysqlCdcFailed {
                reason: reason(&other),
            }
            .into(),
        }
    }
}

/// What a [`MysqlReader`] has done and holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderStatus {
    /// The position up to which the log was read.
    pub read: Lsn,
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
    record: Record,
    /// Files that no table needs and that are not deleted yet.
    doomed: Vec<PartFile>,
    /// The size of all files deleted so far.
    freed: u64,
    delete_error: Option<String>,
}

#[derive(Debug)]
struct Shared {
    log: Arc<Log>,
    owned: Arc<Mutex<Owned>>,
    progress: watch::Sender<Progress>,
    spool: Spool,
    /// The log the server had when the reader started.
    server: ServerLog,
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
        // One that was stopped is refused by its record; one that was attached after the start is in no segment.
        let reads = self.log.reads(table);
        if !reads || self.log.is_new(table) {
            self.check(&owned, table, position)?;
            if !reads {
                return Err(SourceError::Invalid(
                    "the running reader does not have the table; the next one does",
                ));
            }
            self.log.passed(table, position);
        }
        self.let_go(&mut owned).await;
        Ok(())
    }

    fn check(&self, owned: &Owned, table: u32, position: Lsn) -> Result<(), SourceError> {
        let written = self.server.end.max(self.log.end());
        let name = self.name(table)?;
        Ok(owned
            .record
            .check_resume(name, position, self.server.first, written)?)
    }

    /// The table's rows up to `position` are durable in the sink.
    async fn committed(&self, table: u32, position: Lsn) -> Result<(), SourceError> {
        let mut owned = self.owned.lock().await;
        self.check(&owned, table, position)?;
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
    /// The record or the server does not have that position.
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

/// The log a server has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ServerLog {
    /// Where its oldest file starts.
    pub first: Lsn,
    /// Where the log ends.
    pub end: Lsn,
}

impl ServerLog {
    /// A log from `first` to `end`.
    #[must_use]
    pub fn new(first: Place, end: Place) -> Self {
        Self {
            first: first.position(),
            end: end.position(),
        }
    }
}

/// Reads the log of one server for its tables. Cloning it gives the same reader.
#[derive(Debug, Clone)]
pub struct MysqlReader(Arc<Shared>);

impl MysqlReader {
    /// A reader and its driver, which reads the log while it is polled. Dropping the driver closes the connection.
    ///
    /// `stream` must have been asked for from `from` on: the lowest position of the tables, a place where a stream can
    /// start. `server` is the log that the server had just before. `tables` has the tables to read, by numbers of the
    /// caller's choice; `fold` says that the server compares their names without regard to case. The spool must be
    /// empty.
    #[expect(
        clippy::too_many_arguments,
        reason = "each is another thing the caller opened or read"
    )]
    pub fn new<S>(
        record: Record,
        stream: BinlogStream<S>,
        from: Place,
        server: ServerLog,
        tables: BTreeMap<u32, TableName>,
        fold: bool,
        limits: FeedLimits,
        spool: Spool,
        memory: Reservation,
    ) -> (Self, impl Future<Output = ()> + use<S>)
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let start = Start {
            names: record.server().names.clone(),
            place: from,
            files: record.files().clone(),
        };
        let from = from.position();
        let log = Arc::new(Log::new(from, tables.keys().copied()));
        let (progress, receiver) = watch::channel(Progress {
            freed: 0,
            wanted: from,
        });
        let watched = tables
            .iter()
            .map(|(number, name)| (name.database.clone(), name.table.clone(), *number));
        let watched = Watched::new(fold, watched);
        let mut feed = Feed::new(
            stream,
            start,
            watched,
            limits,
            spool.clone(),
            memory,
            receiver,
        );
        let owned = Arc::new(Mutex::new(Owned {
            record,
            doomed: Vec::new(),
            freed: 0,
            delete_error: None,
        }));
        let running = Running(Arc::clone(&log));
        let files = Arc::clone(&owned);
        let driver = async move {
            let Running(log) = &running;
            let why = loop {
                match feed.next().await {
                    Ok(Some(delivery)) => {
                        // The files come first: a start after a crash must know which log the rows came from.
                        let mut owned = files.lock().await;
                        if let Err(error) = owned.record.note_files(feed.files(), from).await {
                            break Ended::Record(error);
                        }
                        drop(owned);
                        log.push(delivery);
                    }
                    Ok(None) => break Ended::Server,
                    Err(error) => break Ended::Feed(error),
                }
            };
            log.finish(why);
        };
        let shared = Shared {
            log,
            owned,
            progress,
            spool,
            server,
            tables: tables
                .into_iter()
                .map(|(number, name)| (number, name.to_string()))
                .collect(),
        };
        (Self(Arc::new(shared)), driver)
    }

    /// The source of a table. `schema` is that of the rows the query reads,
    /// [`TableSchema::rows`](super::rows::TableSchema::rows) of the copy or [`MysqlSource::next_schema`].
    ///
    /// # Errors
    /// The reader does not have the table, or it is not attached in the record.
    pub async fn source(
        &self,
        id: SourceId,
        table: u32,
        schema: SchemaRef,
    ) -> Result<MysqlSource, SourceError> {
        let name = self.0.name(table)?;
        let owned = self.0.owned.lock().await;
        let Some(&TableState::Attached { start }) = owned.record.tables().get(name) else {
            return Err(SourceError::Invalid(
                "the table is not attached to the reader",
            ));
        };
        Ok(MysqlSource {
            shared: Arc::clone(&self.0),
            id,
            table,
            start,
            schema,
            mapping: ColumnMapping::default(),
        })
    }

    /// Reads a table no more: it does not hold files any longer, and it needs a new copy to join again. `position` is
    /// that of its last durable rows.
    ///
    /// # Errors
    /// The reader does not have the table, it is not attached, or the record could not be written.
    pub async fn stop(&self, table: u32, position: Lsn) -> Result<(), SourceError> {
        let name = self.0.name(table)?;
        let mut owned = self.0.owned.lock().await;
        owned.record.stop(name, position).await?;
        self.0.log.leave(table);
        self.0.let_go(&mut owned).await;
        Ok(())
    }

    /// Lets `table` read the log from `start` on: the position of its copy, once the target's commit of it is durable,
    /// or where it begins without one. `gtids` is the server's `gtid_executed`. The running stream does not have the
    /// table; the next reader does.
    ///
    /// # Errors
    /// The table is attached (stop it first), or the record could not be written.
    pub async fn attach(
        &self,
        table: &TableName,
        start: Place,
        gtids: &str,
    ) -> Result<(), SourceError> {
        let mut owned = self.0.owned.lock().await;
        Ok(owned
            .record
            .attach(&table.to_string(), start, gtids)
            .await?)
    }

    /// What the reader has done and holds.
    pub async fn status(&self) -> ReaderStatus {
        let owned = self.0.owned.lock().await;
        let (segments, held) = self.0.log.size();
        let doomed: u64 = owned.doomed.iter().map(|file| file.size).sum();
        ReaderStatus {
            read: self.0.log.end(),
            segments,
            spool_bytes: held + doomed,
            delete_error: owned.delete_error.clone(),
            ended: self.0.log.ended().map(|why| reason(&*why)),
        }
    }
}

/// One table of a [`MysqlReader`].
#[derive(Debug)]
pub struct MysqlSource {
    shared: Arc<Shared>,
    id: SourceId,
    table: u32,
    /// Where the table's copy ends.
    start: Lsn,
    schema: SchemaRef,
    mapping: ColumnMapping,
}

impl MysqlSource {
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
            &krishiv_connector_sdk::ReadLimit::All,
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
                .latest(
                    self.table,
                    &self.schema,
                    &self.mapping,
                    from,
                    &sdk_limit(limit),
                )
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

/// The change log's limit, from the query's. The same limits under the connector SDK's type.
fn sdk_limit(limit: &ReadLimit) -> krishiv_connector_sdk::ReadLimit {
    use krishiv_connector_sdk::ReadLimit as Sdk;
    match limit {
        ReadLimit::SourceDefault => Sdk::SourceDefault,
        ReadLimit::All => Sdk::All,
        ReadLimit::MaxRows(n) => Sdk::MaxRows(*n),
        ReadLimit::MaxFiles(n) => Sdk::MaxFiles(*n),
        ReadLimit::MaxBytes(n) => Sdk::MaxBytes(*n),
        ReadLimit::Composite(all) => Sdk::Composite(all.iter().map(sdk_limit).collect()),
    }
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
/// The unit is not one of a MySQL source.
pub fn open_unit(
    store: Arc<dyn SpoolStore>,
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
    let rows = PartReader::new(store, file, schema);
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

impl StreamSource for MysqlSource {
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

    /// The server keeps or deletes its log by its own settings.
    fn committed_is_destructive(&self) -> bool {
        false
    }
}

#[cfg(test)]
#[path = "source_tests.rs"]
mod tests;
