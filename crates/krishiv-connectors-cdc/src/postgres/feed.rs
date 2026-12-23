// SPDX-License-Identifier: Apache-2.0
//! Reads one slot for all its tables: takes the replication stream apart into [`Segment`]s and keeps the
//! connection alive while it does.
//!
//! The server ends a connection that sends no status for `wal_sender_timeout`, whatever the reason. So the
//! status has its own timer, which also runs while a file is being written and while the spool is full and
//! nothing is read.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::mem;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use krishiv_memory::{MemoryError, Reservation};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::select;
use tokio::sync::watch;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval, sleep_until, timeout};

use super::boundary::{Boundaries, OrderError, Step};
use super::client::{ClientError, ReplicationStream};
use super::frame::ServerFrame;
use super::pgoutput::{Message, Relation};
use super::rows::{Change, RowError, TableSchema};
use super::segment::{Segment, SegmentError, SegmentWriter, Spool};
use super::{Lsn, ProtocolError};

/// The longest time between two statuses.
const STATUS_EVERY: Duration = Duration::from_secs(10);
/// How much of the stream is read between two looks at the memory in use.
const ACCOUNT_EVERY: usize = 64 << 10;

/// How often to send a status to a server with this `wal_sender_timeout` (`None` when it is off): three times
/// within it, and at least every ten seconds.
#[must_use]
pub fn status_interval(wal_sender_timeout: Option<Duration>) -> Duration {
    // A timer cannot have a period of zero.
    let third = wal_sender_timeout.map_or(STATUS_EVERY, |t| t / 3);
    third.clamp(Duration::from_millis(1), STATUS_EVERY)
}

/// The sizes and times a [`Feed`] keeps to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedLimits {
    /// A segment covers at most this much log, unless one transaction is larger.
    pub segment_log_bytes: u64,
    /// Rows are written to files when those in hand reach this size.
    pub batch_bytes: usize,
    /// Reading stops while the files that are still needed have this size, but not before [`Progress::wanted`].
    pub spool_bytes: u64,
    /// A segment is handed over this long after its first boundary, even if it is small.
    pub linger: Duration,
    /// The time between two statuses; see [`status_interval`].
    pub status_every: Duration,
}

/// What the tables have done with the segments, told to the [`Feed`] over a watch channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Progress {
    /// What the server may forget: the slot record's confirmed position
    /// ([`SlotRecord::confirmed`](super::slot::SlotRecord::confirmed)).
    pub confirmed: Lsn,
    /// The size of all segments deleted since the feed started ([`Segment::bytes`]). It only grows.
    pub freed: u64,
    /// The end of the last epoch that a table replays. The feed hands over everything up to it, also when the spool
    /// is full: files are deleted only after a commit, and that epoch cannot be committed before it is read.
    pub wanted: Lsn,
}

/// Why a table stopped. It needs a new copy; the other tables go on.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum StopReason {
    /// The table was truncated, which has no rows to report.
    #[error("the table was truncated")]
    Truncated,
    /// The table's columns have no mapping.
    #[error("the table's columns cannot be read")]
    Columns(#[source] RowError),
    /// The table no longer has a replica identity, so its updates and deletes have no key.
    #[error("the table lost its replica identity: give it a primary key or set REPLICA IDENTITY")]
    NoKey,
    /// A column may have been renamed. Read as a dropped and an added one, its values would be lost.
    #[error(
        "column `{old}` was renamed to `{new}`, or dropped and `{new}` added: the server does not say which"
    )]
    Renamed {
        /// The column that is gone.
        old: String,
        /// The column in its place.
        new: String,
    },
    /// One of its changes cannot be read.
    #[error(transparent)]
    Change(SegmentError),
}

/// A finished segment.
#[derive(Debug)]
pub struct Delivery {
    /// The segment.
    pub segment: Segment,
    /// Why the tables in [`Segment::stopped`] stopped.
    pub reasons: BTreeMap<u32, StopReason>,
}

/// The slot cannot be read on. Every table can go on from its position with a new feed, except after
/// [`Self::Memory`] and [`Self::SpoolTooSmall`], which come back until a limit is raised.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum FeedError {
    /// The connection failed.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// A message is not the protocol.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    /// The messages came in an impossible order.
    #[error(transparent)]
    Order(#[from] OrderError),
    /// A segment cannot be written.
    #[error(transparent)]
    Segment(#[from] SegmentError),
    /// The server sent a change of a table it had not described.
    #[error("the server sent a change of the table with OID {table} without its columns")]
    NoColumns {
        /// The table's OID.
        table: u32,
    },
    /// The server does not take a status.
    #[error("the Postgres server took no status message for {0:?}")]
    Stuck(Duration),
    /// The memory pool refused what the rows in hand need.
    #[error(
        "the Postgres reader needs more memory: raise the memory limit or lower the batch size"
    )]
    Memory(#[source] MemoryError),
    /// One segment alone fills the spool.
    #[error(
        "a transaction needs more than the spool's limit of {limit} bytes ({written} are written): raise the limit"
    )]
    SpoolTooSmall {
        /// The size of the segment's files so far.
        written: u64,
        /// The limit.
        limit: u64,
    },
    /// The [`Progress`] channel is closed: nobody wants the segments any more.
    #[error("the Postgres reader was stopped")]
    Abandoned,
}

/// Reads one slot.
///
/// Call [`Self::next`] again right after each segment: no status is sent between two calls. After an error, or
/// when a call is dropped half-way, the segment in hand is lost and a new feed has to read it again.
#[derive(Debug)]
pub struct Feed<S> {
    link: Link<S>,
    limits: FeedLimits,
    spool: Spool,
    boundaries: Boundaries,
    writer: SegmentWriter,
    number: u64,
    /// The OIDs of the tables to read, without those that stopped.
    tables: BTreeSet<u32>,
    schemas: BTreeMap<u32, Arc<TableSchema>>,
    reasons: BTreeMap<u32, StopReason>,
    /// The commit time of the open transaction.
    commit_time: i64,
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

impl<S: AsyncRead + AsyncWrite + Unpin> Feed<S> {
    /// Reads the changes of `tables` (OIDs) from `stream`, which was started at the boundary `from`.
    ///
    /// The files go to `spool`, which must be empty, and the rows in hand are counted in `memory`.
    /// Call it inside a tokio runtime with a clock.
    #[must_use]
    pub fn new(
        stream: ReplicationStream<S>,
        from: Lsn,
        tables: BTreeSet<u32>,
        limits: FeedLimits,
        spool: Spool,
        memory: Reservation,
        progress: watch::Receiver<Progress>,
    ) -> Self {
        let every = limits.status_every.max(Duration::from_millis(1));
        let mut timer = interval(every);
        timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Self {
            link: Link {
                stream,
                timer,
                every,
                progress,
                received: from,
            },
            limits,
            boundaries: Boundaries::new(from, limits.segment_log_bytes),
            writer: SegmentWriter::new(spool.clone(), 0, from, limits.batch_bytes),
            spool,
            number: 0,
            tables,
            schemas: BTreeMap::new(),
            reasons: BTreeMap::new(),
            commit_time: 0,
            due: None,
            delivered: 0,
            handed: from,
            memory,
            unaccounted: 0,
        }
    }

    /// The next segment, or `None` when the server ends the stream because it shuts down.
    ///
    /// Segments follow each other without a gap. One without files only moves the position.
    ///
    /// # Errors
    /// See [`FeedError`].
    pub async fn next(&mut self) -> Result<Option<Delivery>, FeedError> {
        loop {
            let due = self.due.filter(|_| !self.boundaries.in_transaction());
            let written = self.writer.written();
            let Progress { freed, wanted, .. } = self.link.progress();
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
            match self.link.event(!hold, due).await? {
                Event::Progress => {}
                Event::Due => return self.cut().await.map(Some),
                Event::Frame(None) => return Ok(None),
                Event::Frame(Some(ServerFrame::Keepalive {
                    server_end,
                    reply_requested,
                })) => {
                    if self.boundaries.keepalive(server_end).is_some() {
                        self.boundary();
                    }
                    if reply_requested {
                        self.link.status().await?;
                    }
                }
                Event::Frame(Some(ServerFrame::Data { start, payload, .. })) => {
                    self.unaccounted += payload.len();
                    let message = Message::decode(payload)?;
                    if let Some(delivery) = self.message(start, &message).await? {
                        return Ok(Some(delivery));
                    }
                }
            }
        }
    }

    /// Takes one message, and returns the segment that had to end before it.
    async fn message(
        &mut self,
        lsn: Lsn,
        message: &Message,
    ) -> Result<Option<Delivery>, FeedError> {
        let step = self.boundaries.message(message)?;
        let before = match step {
            Step::CutBefore(end) => Some(self.finish(end).await?),
            Step::Boundary(end) => {
                self.writer.commit(end)?;
                self.boundary();
                None
            }
            Step::Continue => None,
        };
        match message {
            Message::Begin { time, .. } => self.commit_time = *time,
            Message::Relation(relation) if self.tables.contains(&relation.id) => {
                match self.described(relation) {
                    Ok(Some(new)) => {
                        self.schemas.insert(relation.id, Arc::new(new));
                    }
                    Ok(None) => {}
                    Err(reason) => self.stop(relation.id, reason).await?,
                }
            }
            Message::Insert { relation, new } => {
                self.change(*relation, Change::Insert(new), lsn).await?;
            }
            Message::Update { relation, old, new } => {
                self.change(*relation, Change::Update(old.as_ref(), new), lsn)
                    .await?;
            }
            Message::Delete { relation, old } => {
                self.change(*relation, Change::Delete(old), lsn).await?;
            }
            Message::Truncate { relations, .. } => {
                for table in relations {
                    if self.tables.contains(table) {
                        self.stop(*table, StopReason::Truncated).await?;
                    }
                }
            }
            Message::Relation(_)
            | Message::Commit { .. }
            | Message::Origin { .. }
            | Message::Type { .. } => {}
        }
        Ok(before)
    }

    async fn change(&mut self, table: u32, change: Change<'_>, lsn: Lsn) -> Result<(), FeedError> {
        if !self.tables.contains(&table) {
            return Ok(());
        }
        let Some(schema) = self.schemas.get(&table) else {
            return Err(FeedError::NoColumns { table });
        };
        let push = self
            .writer
            .push(table, schema, change, lsn, self.commit_time);
        match self.link.during(push).await? {
            Ok(()) => {}
            // The writer has stopped the table already.
            Err(e) if e.stopped_table() == Some(table) => {
                self.forget(table, StopReason::Change(e));
            }
            Err(e) => return Err(e.into()),
        }
        if self.unaccounted >= ACCOUNT_EVERY {
            self.account()?;
        }
        Ok(())
    }

    /// The columns of a table that the server describes, `None` when they are the ones in use. It describes a table
    /// again after any change to it, also one that changed no column.
    fn described(&self, relation: &Relation) -> Result<Option<TableSchema>, StopReason> {
        let new = TableSchema::new(relation).map_err(StopReason::Columns)?;
        if !new.has_key() {
            return Err(StopReason::NoKey);
        }
        let Some(old) = self.schemas.get(&relation.id) else {
            return Ok(Some(new));
        };
        if let Some((name, old)) = new.renamed(old) {
            let new = name.to_owned();
            return Err(StopReason::Renamed { old, new });
        }
        Ok((**old != new).then_some(new))
    }

    async fn stop(&mut self, table: u32, reason: StopReason) -> Result<(), FeedError> {
        self.link.during(self.writer.stop(table)).await??;
        self.forget(table, reason);
        Ok(())
    }

    fn forget(&mut self, table: u32, reason: StopReason) {
        self.tables.remove(&table);
        self.schemas.remove(&table);
        self.reasons.insert(table, reason);
    }

    /// The segment in hand has a boundary it can end at.
    fn boundary(&mut self) {
        self.due
            .get_or_insert_with(|| Instant::now() + self.limits.linger);
    }

    async fn cut(&mut self) -> Result<Delivery, FeedError> {
        let end = self.boundaries.cut();
        self.finish(end).await
    }

    /// Ends the segment in hand at `end` and starts the next one there.
    async fn finish(&mut self, end: Lsn) -> Result<Delivery, FeedError> {
        self.number += 1;
        self.due = None;
        let next = SegmentWriter::new(
            self.spool.clone(),
            self.number,
            end,
            self.limits.batch_bytes,
        );
        let writer = mem::replace(&mut self.writer, next);
        let segment = self.link.during(writer.finish(end)).await??;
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

/// What a [`Link`] waited for.
enum Event {
    /// The next message, or the end of the stream.
    Frame(Option<ServerFrame>),
    /// The tables moved on.
    Progress,
    /// The segment in hand is due.
    Due,
}

/// The connection and its status timer.
#[derive(Debug)]
struct Link<S> {
    stream: ReplicationStream<S>,
    timer: Interval,
    every: Duration,
    progress: watch::Receiver<Progress>,
    /// The highest position the server has told.
    received: Lsn,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Link<S> {
    fn progress(&mut self) -> Progress {
        *self.progress.borrow_and_update()
    }

    /// Waits for the first event, sending statuses meanwhile. Frames are read only when `read` is set.
    async fn event(&mut self, read: bool, due: Option<Instant>) -> Result<Event, FeedError> {
        loop {
            select! {
                biased;
                _ = self.timer.tick() => {}
                changed = self.progress.changed() => {
                    return changed.map(|()| Event::Progress).map_err(|_| FeedError::Abandoned);
                }
                () = at(due) => return Ok(Event::Due),
                frame = self.stream.next(), if read => {
                    let frame = frame?;
                    let told = match &frame {
                        Some(ServerFrame::Data { start, server_end, .. }) => *start.max(server_end),
                        Some(ServerFrame::Keepalive { server_end, .. }) => *server_end,
                        None => Lsn(0),
                    };
                    self.received = self.received.max(told);
                    return Ok(Event::Frame(frame));
                }
            }
            self.status().await?;
        }
    }

    /// Runs `work` to its end, sending statuses meanwhile.
    async fn during<T>(&mut self, work: impl Future<Output = T>) -> Result<T, FeedError> {
        let mut work = pin!(work);
        loop {
            select! {
                biased;
                done = &mut work => return Ok(done),
                _ = self.timer.tick() => {}
            }
            self.status().await?;
        }
    }

    async fn status(&mut self) -> Result<(), FeedError> {
        let confirmed = self.progress.borrow().confirmed;
        let send = self.stream.confirm(self.received.max(confirmed), confirmed);
        // A server that is gone takes nothing, and the timer cannot run while this waits.
        match timeout(self.every, send).await {
            Ok(sent) => Ok(sent?),
            Err(_) => Err(FeedError::Stuck(self.every)),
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
