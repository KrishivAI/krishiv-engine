// SPDX-License-Identifier: Apache-2.0
//! Reads one server's binary log for all the tables of a pipeline, and takes it apart into
//! [`Segment`](super::segment::Segment)s.
//!
//! The log holds the changes of every table of the server and statements besides. A change of a watched table becomes
//! a row. A statement that changed rows without logging them stops the tables it named, and one this reader does not
//! know stops all of them: a wrong copy is worse than a stopped one.

use std::collections::{BTreeMap, BTreeSet};
use std::mem;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use krishiv_memory::{MemoryError, Reservation};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::select;
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};

use super::boundary::{Boundaries, OrderError, Step};
use super::client::{BinlogStream, ClientError};
use super::event::{Decoder, Event, EventError, Header, Payload, Rows, TableMap, inner};
use super::position::{FileNames, Place};
use super::rows::{Change, RowError, TableSchema};
use super::segment::{SegmentError, SegmentWriter, Spool};
use super::statement::{Harm, Name, Statement, version_number};
use crate::spool::Lsn;

/// How much of the log is read between two looks at the memory in use.
const ACCOUNT_EVERY: usize = 64 << 10;
/// The table number of an event that only ends a statement.
const NO_TABLE: u64 = 0xff_ffff;

/// The sizes and times a [`Feed`] keeps to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedLimits {
    /// A segment takes this much log and what is left of the transaction it then stands in.
    pub segment_log_bytes: u64,
    /// Rows are written to files when those in hand reach this size.
    pub batch_bytes: usize,
    /// Reading stops while the files that are still needed have this size, but not before [`Progress::wanted`].
    pub spool_bytes: u64,
    /// The most a compressed transaction may have when it is unpacked.
    pub transaction_bytes: u64,
    /// A segment is handed over this long after its first boundary, even if it is small.
    pub linger: Duration,
    /// The connection counts as dead when the server says nothing for this long. It must be longer than the time
    /// between two heartbeats the server was asked for.
    pub silence: Duration,
}

/// What the tables have done with the segments, told to the [`Feed`] over a watch channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Progress {
    /// The size of all segments deleted since the feed started
    /// ([`Segment::bytes`](super::segment::Segment::bytes)). It only grows.
    pub freed: u64,
    /// The end of the last epoch that a table replays. The feed hands over everything up to it, also when the spool
    /// is full: files are deleted only after a commit, and that epoch cannot be committed before it is read.
    pub wanted: Lsn,
}

/// The tables to read, each with a number the pipeline gave it.
#[derive(Debug, Clone, Default)]
pub struct Watched {
    tables: BTreeMap<Name, u32>,
    fold: bool,
}

impl Watched {
    /// The tables as (database, table, number). `fold`: the server compares names without case
    /// (`lower_case_table_names` is not 0).
    #[must_use]
    pub fn new(fold: bool, tables: impl IntoIterator<Item = (String, String, u32)>) -> Self {
        let mut watched = Self {
            tables: BTreeMap::new(),
            fold,
        };
        for (database, table, number) in tables {
            let name = watched.name(&database, &table);
            watched.tables.insert(name, number);
        }
        watched
    }

    fn folded(&self, name: &str) -> String {
        if self.fold {
            name.to_lowercase()
        } else {
            name.to_owned()
        }
    }

    fn name(&self, database: &str, table: &str) -> Name {
        Name {
            database: self.folded(database),
            table: self.folded(table),
        }
    }

    fn number(&self, database: &str, table: &str) -> Option<u32> {
        self.tables.get(&self.name(database, table)).copied()
    }

    fn of_database(&self, database: &str) -> Vec<u32> {
        let database = self.folded(database);
        let of = self.tables.iter().filter(|(n, _)| n.database == database);
        of.map(|(_, number)| *number).collect()
    }
}

/// Why a table stopped. It needs a new copy; the other tables go on.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum StopReason {
    /// A statement changed its rows and the log does not show which.
    #[error("{0}, and the binary log does not show the rows this changed")]
    Statement(&'static str),
    /// Its database was dropped.
    #[error("its database was dropped")]
    DatabaseDropped,
    /// A statement that this reader does not know. It may have changed any table.
    #[error(
        "the binary log has a statement at {0} that may have changed the table's rows without logging them"
    )]
    Unknown(Place),
    /// Rows loaded by a statement.
    #[error("the binary log has a LOAD DATA as a statement at {0}, without its rows")]
    Load(Place),
    /// Its rows belong to an XA transaction, and whether that is committed is not known yet.
    #[error("the table was changed in an XA transaction, which is not supported")]
    Prepared,
    /// Its rows were logged and undone.
    #[error("the binary log has rows of the table that were rolled back")]
    RolledBack,
    /// An update was logged as a part of a JSON value.
    #[error(
        "the binary log has only parts of the table's JSON values: SET GLOBAL binlog_row_value_options = ''"
    )]
    Partial,
    /// The table's columns have no mapping, or the event does not have what it must.
    #[error("the table's rows cannot be read")]
    Columns(#[source] RowError),
    /// One of its changes cannot be written.
    #[error(transparent)]
    Change(SegmentError),
}

impl From<Harm> for StopReason {
    fn from(harm: Harm) -> Self {
        Self::Statement(match harm {
            Harm::Truncated => "the table was truncated",
            Harm::Dropped => "the table was dropped",
            Harm::Renamed => "the table was renamed",
            Harm::Partitions => "partitions of the table were dropped, emptied or exchanged",
            Harm::Tablespace => "the table's tablespace was discarded or imported",
            Harm::Cascade => {
                "the table got a foreign key with ON DELETE or ON UPDATE CASCADE or SET NULL"
            }
            Harm::Generated => {
                "a column of the table was redefined with a generated value, which changes rows without logging them"
            }
            Harm::Altered => "the table was altered in a way this reader does not know",
        })
    }
}

/// A finished segment, and why the tables that stopped in it did.
pub type Delivery = crate::spool::log::Delivery<TableSchema, StopReason>;

/// The log cannot be read on. Every table can go on from its position with a new feed, except after an error that
/// comes back until something is changed: [`Self::Memory`], [`Self::SpoolTooSmall`], [`Self::OtherLog`] and an event
/// that cannot be read.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum FeedError {
    /// The connection failed.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// An event cannot be read.
    #[error("the event of the binary log at {place} cannot be read")]
    Event {
        /// Where it starts.
        place: Place,
        /// Why.
        #[source]
        source: EventError,
    },
    /// The code that reads an event failed.
    #[error("the event of the binary log at {0} cannot be read: its decoder failed")]
    Decoder(Place),
    /// The events do not follow on each other.
    #[error(transparent)]
    Order(#[from] OrderError),
    /// A segment cannot be written.
    #[error(transparent)]
    Segment(#[from] SegmentError),
    /// Rows of a table that the server had not described.
    #[error("the binary log has rows at {0} of a table it did not describe")]
    NoColumns(Place),
    /// The file is not the one that was read before under this name.
    #[error(
        "binary log file number {file} is not the one read before: the server's log was reset or it is another server"
    )]
    OtherLog {
        /// The number in its name.
        file: u32,
    },
    /// The server said nothing, not even that nothing happened.
    #[error("the MySQL server sent nothing for {0:?}")]
    Silent(Duration),
    /// The memory pool refused what the rows in hand need.
    #[error("the MySQL reader needs more memory: raise the memory limit or lower the batch size")]
    Memory(#[source] MemoryError),
    /// One segment alone fills the spool.
    #[error(
        "a transaction needs more than the spool's limit of {limit} bytes ({written} are written): raise spoolBytes"
    )]
    SpoolTooSmall {
        /// The size of the segment's files so far.
        written: u64,
        /// The limit.
        limit: u64,
    },
    /// The [`Progress`] channel is closed: nobody wants the segments any more.
    #[error("the MySQL reader was stopped")]
    Abandoned,
}

/// A table's columns, with the bytes they were read from.
#[derive(Debug)]
struct Described {
    map: TableMap,
    schema: Arc<TableSchema>,
}

/// Reads one server's log.
///
/// After an error, or when a call of [`Self::next`] is dropped half-way, the segment in hand is lost and a new feed has
/// to read it again.
#[derive(Debug)]
pub struct Feed<S> {
    link: Link<S>,
    limits: FeedLimits,
    spool: Spool,
    decoder: Decoder,
    /// The server's version, as 80403 for 8.4.3.
    server: u32,
    boundaries: Boundaries,
    writer: SegmentWriter,
    number: u64,
    watched: Watched,
    /// When each file was made, by its number.
    files: BTreeMap<u32, u32>,
    /// The tables that have not stopped.
    tables: BTreeSet<u32>,
    schemas: BTreeMap<u32, Described>,
    /// What the server's table numbers mean in the open transaction; `None` for a table that is not watched.
    maps: BTreeMap<u64, Option<u32>>,
    /// The tables with rows in the open transaction.
    touched: BTreeSet<u32>,
    /// The rows since the last boundary.
    rows: u64,
    reasons: BTreeMap<u32, StopReason>,
    /// When the segment in hand is handed over; none while it has no boundary after its start.
    due: Option<Instant>,
    /// The size of all segments handed over.
    delivered: u64,
    /// The end of the last segment handed over.
    handed: Lsn,
    memory: Reservation,
    /// How much was read since the reservation was last adjusted.
    unaccounted: usize,
}

/// Where a [`Feed`] starts.
#[derive(Debug, Clone)]
pub struct Start {
    /// The names of the server's files.
    pub names: FileNames,
    /// The boundary the stream was asked for from.
    pub place: Place,
    /// When the files that were read before were made, by their number.
    pub files: BTreeMap<u32, u32>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Feed<S> {
    /// Reads the changes of the `watched` tables from `stream`.
    ///
    /// The files go to `spool`, which must be empty, and the rows in hand are counted in `memory`.
    /// Call it inside a tokio runtime with a clock.
    #[must_use]
    pub fn new(
        stream: BinlogStream<S>,
        start: Start,
        watched: Watched,
        limits: FeedLimits,
        spool: Spool,
        memory: Reservation,
        progress: watch::Receiver<Progress>,
    ) -> Self {
        let from = start.place.position();
        Self {
            link: Link {
                stream,
                progress,
                silence: limits.silence,
                dead: None,
            },
            limits,
            decoder: Decoder::default(),
            server: 0,
            boundaries: Boundaries::new(start.names, start.place, limits.segment_log_bytes),
            writer: SegmentWriter::new(spool.clone(), 0, from, limits.batch_bytes),
            spool,
            number: 0,
            tables: watched.tables.values().copied().collect(),
            watched,
            files: start.files,
            schemas: BTreeMap::new(),
            maps: BTreeMap::new(),
            touched: BTreeSet::new(),
            rows: 0,
            reasons: BTreeMap::new(),
            due: None,
            delivered: 0,
            handed: from,
            memory,
            unaccounted: 0,
        }
    }

    /// When the files read so far were made, by their number. Two files with one name differ in this.
    #[must_use]
    pub fn files(&self) -> &BTreeMap<u32, u32> {
        &self.files
    }

    /// The next segment, or `None` when the server ends the stream because it shuts down.
    ///
    /// Segments follow each other without a gap. One without files only moves the position.
    ///
    /// # Errors
    /// See [`FeedError`].
    pub async fn next(&mut self) -> Result<Option<Delivery>, FeedError> {
        loop {
            let due = self.due.filter(|_| self.boundaries.is_whole());
            let written = self.writer.written();
            let Progress { freed, wanted } = self.link.progress();
            let waiting = self.delivered.saturating_sub(freed);
            let full = waiting.saturating_add(written) >= self.limits.spool_bytes;
            if full && due.is_some() && written > 0 {
                return self.cut().await.map(Some);
            }
            let hold = full && self.handed >= wanted;
            if hold && waiting == 0 {
                return Err(FeedError::SpoolTooSmall {
                    written,
                    limit: self.limits.spool_bytes,
                });
            }
            match self.link.heard(!hold, due).await? {
                Heard::Progress => {}
                Heard::Due => return self.cut().await.map(Some),
                Heard::Event(None) => return Ok(None),
                Heard::Event(Some(bytes)) => {
                    self.unaccounted += bytes.len();
                    if let Some(delivery) = self.event(&bytes).await? {
                        return Ok(Some(delivery));
                    }
                }
            }
        }
    }

    /// Takes one event, and returns the segment if it ends there.
    async fn event(&mut self, bytes: &Bytes) -> Result<Option<Delivery>, FeedError> {
        let place = self.boundaries.at();
        let (header, event) = guarded(place, || self.decoder.read(bytes))?
            .map_err(|source| FeedError::Event { place, source })?;
        let statement = self.statement(place, &event)?;
        let step = self.boundaries.event(&header, &event, statement.as_ref())?;
        match &event {
            Event::Format { version, .. } => {
                self.server = version_number(version);
                let file = self.boundaries.at().file();
                if *self.files.entry(file).or_insert(header.time) != header.time {
                    return Err(FeedError::OtherLog { file });
                }
            }
            Event::Payload(payload) => self.payload(place, payload).await?,
            _ => self.content(place, &header, event, statement).await?,
        }
        if !self.boundaries.is_open() {
            self.maps.clear();
            self.touched.clear();
        }
        let Step::Boundary { end, full } = step else {
            return Ok(None);
        };
        let end = end.position();
        self.rows = 0;
        self.writer.commit(end)?;
        if full {
            return self.finish(end).await.map(Some);
        }
        self.due
            .get_or_insert_with(|| Instant::now() + self.limits.linger);
        Ok(None)
    }

    fn statement(&self, place: Place, event: &Event) -> Result<Option<Statement>, FeedError> {
        match event {
            Event::Query(query) => guarded(place, || Statement::read(query, self.server)).map(Some),
            _ => Ok(None),
        }
    }

    /// The events of a compressed transaction. They have no place of their own.
    async fn payload(&mut self, place: Place, payload: &Payload) -> Result<(), FeedError> {
        let failed = |source| FeedError::Event { place, source };
        let mut events = payload
            .events(self.limits.transaction_bytes)
            .map_err(failed)?;
        let mut open = false;
        while let Some(bytes) = guarded(place, || events.next())?.map_err(failed)? {
            self.unaccounted += bytes.len();
            let (header, event) = guarded(place, || inner(&bytes))?.map_err(failed)?;
            let statement = self.statement(place, &event)?;
            match (&event, &statement) {
                (Event::Query(_), Some(Statement::Begin)) if open => {
                    return Err(OrderError::Nested.into());
                }
                (Event::Query(_), Some(Statement::Begin)) => open = true,
                (Event::Table(_) | Event::Rows(_) | Event::PartialRows { .. }, _) if !open => {
                    return Err(OrderError::Outside.into());
                }
                (Event::Commit | Event::Prepare, _)
                | (_, Some(Statement::Commit | Statement::Rollback))
                    // The guard also closes the transaction when one is open.
                    if !mem::take(&mut open) =>
                {
                    return Err(OrderError::Outside.into());
                }
                _ => {}
            }
            self.content(place, &header, event, statement).await?;
        }
        if open {
            return Err(OrderError::Torn(place).into());
        }
        Ok(())
    }

    /// Does what an event says to the watched tables.
    async fn content(
        &mut self,
        place: Place,
        header: &Header,
        event: Event,
        statement: Option<Statement>,
    ) -> Result<(), FeedError> {
        match event {
            Event::Query(_) => match statement {
                Some(Statement::Rollback | Statement::RollbackTo) => {
                    self.stop_touched(|| StopReason::RolledBack).await?;
                }
                Some(Statement::Harms(names, harm)) => {
                    for name in names {
                        if let Some(table) = self.watched.number(&name.database, &name.table) {
                            self.stop(table, harm.into()).await?;
                        }
                    }
                }
                Some(Statement::DropDatabase(name)) => {
                    for table in self.watched.of_database(&name) {
                        self.stop(table, StopReason::DatabaseDropped).await?;
                    }
                }
                Some(Statement::Other) => self.stop_all(|| StopReason::Unknown(place)).await?,
                Some(Statement::Begin | Statement::Commit | Statement::Harmless) | None => {}
            },
            Event::Load => self.stop_all(|| StopReason::Load(place)).await?,
            Event::Prepare => self.stop_touched(|| StopReason::Prepared).await?,
            Event::Table(map) => self.described(place, map).await?,
            Event::PartialRows { table } => {
                if let Some(table) = self.table(place, table)? {
                    self.stop(table, StopReason::Partial).await?;
                }
            }
            Event::Rows(rows) => {
                if rows.table == NO_TABLE && rows.data.is_empty() {
                    return Ok(());
                }
                if let Some(table) = self.table(place, rows.table)? {
                    self.changes(place, header, table, &rows).await?;
                }
            }
            Event::Payload(_) => {
                return Err(FeedError::Event {
                    place,
                    source: EventError::Form,
                });
            }
            Event::Rotate { .. }
            | Event::Format { .. }
            | Event::Heartbeat
            | Event::Gtid
            | Event::Commit
            | Event::Nothing => {}
        }
        Ok(())
    }

    /// The watched table behind a number of the server's, if it has not stopped.
    fn table(&self, place: Place, id: u64) -> Result<Option<u32>, FeedError> {
        let table = self.maps.get(&id).ok_or(FeedError::NoColumns(place))?;
        Ok(table.filter(|t| self.tables.contains(t)))
    }

    async fn described(&mut self, place: Place, map: TableMap) -> Result<(), FeedError> {
        // A name that is no UTF-8 is not the name of a watched table.
        let name = std::str::from_utf8(&map.database)
            .ok()
            .zip(std::str::from_utf8(&map.table).ok());
        let table = name.and_then(|(database, table)| self.watched.number(database, table));
        self.maps.insert(map.id, table);
        let Some(table) = table.filter(|t| self.tables.contains(t)) else {
            return Ok(());
        };
        if let Some(old) = self.schemas.get(&table)
            && (&old.map.types, &old.map.settings, &old.map.optional)
                == (&map.types, &map.settings, &map.optional)
        {
            return Ok(());
        }
        match guarded(place, || TableSchema::new(&map))? {
            Ok(new) => {
                let schema = match self.schemas.remove(&table) {
                    Some(old) if *old.schema == new => old.schema,
                    _ => Arc::new(new),
                };
                self.schemas.insert(table, Described { map, schema });
                Ok(())
            }
            Err(e) => self.stop(table, StopReason::Columns(e)).await,
        }
    }

    async fn changes(
        &mut self,
        place: Place,
        header: &Header,
        table: u32,
        rows: &Rows,
    ) -> Result<(), FeedError> {
        let schema = match self.schemas.get(&table) {
            Some(described) => Arc::clone(&described.schema),
            None => return Err(FeedError::NoColumns(place)),
        };
        self.touched.insert(table);
        let time = i64::from(header.time) * 1_000_000;
        let mut changes = match guarded(place, || schema.changes(rows))? {
            Ok(changes) => changes,
            Err(e) => return self.stop(table, StopReason::Columns(e)).await,
        };
        while let Some(change) = guarded(place, || changes.next())? {
            match change {
                Ok(change) => {
                    if !self.change(table, &schema, &change, time).await? {
                        return Ok(());
                    }
                    // One event can have many rows, which take more memory than its bytes.
                    if self.writer.held() >= self.memory.size() + ACCOUNT_EVERY {
                        self.account()?;
                    }
                }
                Err(e) => return self.stop(table, StopReason::Columns(e)).await,
            }
        }
        if self.unaccounted >= ACCOUNT_EVERY {
            self.account()?;
        }
        Ok(())
    }

    /// Writes one change; false when that stopped the table.
    async fn change(
        &mut self,
        table: u32,
        schema: &Arc<TableSchema>,
        change: &Change,
        time: i64,
    ) -> Result<bool, FeedError> {
        let row = Lsn(self.rows);
        self.rows += 1;
        match self.writer.push(table, schema, change, row, time).await {
            Ok(()) => Ok(true),
            // The writer has stopped the table already.
            Err(e) if e.stopped_table() == Some(table) => {
                self.forget(table, StopReason::Change(e));
                Ok(false)
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn stop_all(&mut self, reason: impl Fn() -> StopReason) -> Result<(), FeedError> {
        for table in self.tables.clone() {
            self.stop(table, reason()).await?;
        }
        Ok(())
    }

    async fn stop_touched(&mut self, reason: impl Fn() -> StopReason) -> Result<(), FeedError> {
        for table in mem::take(&mut self.touched) {
            self.stop(table, reason()).await?;
        }
        Ok(())
    }

    /// Stops a table at the last boundary, unless it has stopped before.
    async fn stop(&mut self, table: u32, reason: StopReason) -> Result<(), FeedError> {
        if self.tables.contains(&table) {
            self.writer.stop(table).await?;
            self.forget(table, reason);
        }
        Ok(())
    }

    fn forget(&mut self, table: u32, reason: StopReason) {
        self.tables.remove(&table);
        self.schemas.remove(&table);
        self.reasons.insert(table, reason);
    }

    async fn cut(&mut self) -> Result<Delivery, FeedError> {
        let end = self.boundaries.last().position();
        self.finish(end).await
    }

    /// Ends the segment in hand at `end` and starts the next one there.
    async fn finish(&mut self, end: Lsn) -> Result<Delivery, FeedError> {
        self.number += 1;
        self.due = None;
        self.boundaries.next_segment();
        let next = SegmentWriter::new(
            self.spool.clone(),
            self.number,
            end,
            self.limits.batch_bytes,
        );
        let segment = mem::replace(&mut self.writer, next).finish(end).await?;
        self.delivered += segment.bytes();
        self.handed = end;
        self.account()?;
        Ok(Delivery {
            segment,
            reasons: mem::take(&mut self.reasons),
        })
    }

    /// Makes the reservation as large as the memory in use.
    fn account(&mut self) -> Result<(), FeedError> {
        self.unaccounted = 0;
        let (held, reserved) = (self.writer.held(), self.memory.size());
        if held > reserved {
            self.memory
                .try_grow(held - reserved)
                .map_err(FeedError::Memory)?;
        } else {
            self.memory.shrink(reserved - held);
        }
        Ok(())
    }
}

/// Runs a decoder. What it reads comes from outside, and a mistake in it must end the reader, not the process's task.
fn guarded<T>(place: Place, decode: impl FnOnce() -> T) -> Result<T, FeedError> {
    // Nothing the closure changed is used after a panic: the feed ends with the error.
    catch_unwind(AssertUnwindSafe(decode)).map_err(|_| FeedError::Decoder(place))
}

/// What a [`Link`] waited for.
enum Heard {
    /// The next event, or the end of the stream.
    Event(Option<Bytes>),
    /// The tables moved on.
    Progress,
    /// The segment in hand is due.
    Due,
}

/// The connection.
#[derive(Debug)]
struct Link<S> {
    stream: BinlogStream<S>,
    progress: watch::Receiver<Progress>,
    silence: Duration,
    /// When a server that has sent nothing is lost, while its events are read.
    dead: Option<Instant>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Link<S> {
    fn progress(&mut self) -> Progress {
        *self.progress.borrow_and_update()
    }

    /// Waits for what comes first. Events are read only when `read` is set.
    async fn heard(&mut self, read: bool, due: Option<Instant>) -> Result<Heard, FeedError> {
        // The time runs from the first wait without an event, however often the tables move on meanwhile. It does
        // not run while the reader itself holds the server back.
        self.dead = read.then(|| self.dead.unwrap_or_else(|| Instant::now() + self.silence));
        let dead = self.dead;
        select! {
            biased;
            changed = self.progress.changed() => {
                changed.map(|()| Heard::Progress).map_err(|_| FeedError::Abandoned)
            }
            () = at(due) => Ok(Heard::Due),
            event = self.stream.next(), if read => {
                self.dead = None;
                Ok(Heard::Event(event?))
            }
            () = at(dead) => Err(FeedError::Silent(self.silence)),
        }
    }
}

async fn at(due: Option<Instant>) {
    match due {
        Some(due) => sleep_until(due).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
#[path = "feed_tests.rs"]
pub(super) mod tests;
