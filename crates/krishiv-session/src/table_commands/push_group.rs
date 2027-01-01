// SPDX-License-Identifier: Apache-2.0
//! Push ingest streams into one table share its commits: many small streams would otherwise make
//! a table version each, one after another.
//!
//! A [`Window`] collects the groups of the streams that are open at the same time; the last one to
//! hand its group in (or to leave) starts the commit, which holds every group's rows and moves
//! every stream's mark. Only streams that one `INSERT` could stand for share a window: the same
//! principal (so the table's history and the audit log name the right one), the same session
//! settings and the same columns. Per table one commit runs at a time.
//!
//! A stream whose own check fails (access, the table's columns, its mark) leaves the commit
//! alone. When the shared write fails, each group is written by itself, so one bad row fails only
//! its own stream. After a commit of unknown outcome the marks are read again: a group whose mark
//! moved is in the table, any other gets the error and no offset.
//!
//! One call at a time uses a stream id: a new call ends the older one of this runtime at once
//! ([`Call`]). Calls of other servers are told apart by the mark alone, at the commit.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use arrow_schema::SchemaRef;
use krishiv_common::error::{
    ErrorClass, KrishivError, KrishivIngestFenced, KrishivIngestTableChanged,
};
use krishiv_exec::planner::{
    INGEST_MARK_OPTION, IngestMark, IngestMarks, SpilledTable, shown_offset,
};
use krishiv_exec::{Executor, WorkloadClass};
use krishiv_plan::analyzer::{Principal, TableColumn};
use tokio::sync::{oneshot, watch};

use super::declared_writes::refuse_changed_columns;
use super::ingest::{IngestTarget, columns_of};
use super::row_level::Swept;
use crate::ingest_streams::Record;
use crate::session::{Session, internal};

/// SQLSTATE of a commit that may or may not have happened.
const UNKNOWN_OUTCOME: &str = "40003";

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The tables of a runtime with open push ingest streams.
#[derive(Debug, Default)]
pub(crate) struct PushGroups {
    lanes: Mutex<HashMap<Vec<String>, Weak<Lane>>>,
}

impl PushGroups {
    /// The lane of the table named `table` (its resolved name). It lives as long as its streams.
    pub(super) fn lane(&self, table: Vec<String>) -> Arc<Lane> {
        let mut lanes = locked(&self.lanes);
        if let Some(lane) = lanes.get(&table).and_then(Weak::upgrade) {
            return lane;
        }
        lanes.retain(|_, lane| lane.strong_count() > 0);
        let lane = Arc::new(Lane::default());
        lanes.insert(table, Arc::downgrade(&lane));
        lane
    }
}

/// The push ingest commits of one table.
#[derive(Debug, Default)]
pub(super) struct Lane {
    /// Held by the commit that runs.
    turn: tokio::sync::Mutex<()>,
    /// The windows that still take groups. Few: one for each distinct [`ShareKey`].
    windows: Mutex<Vec<(ShareKey, Arc<Window>)>>,
    /// The call that uses each stream id now; the sender's value says that a newer one took over.
    calls: Mutex<HashMap<String, Arc<watch::Sender<bool>>>>,
}

impl Lane {
    /// Waits for the commit that runs. The later ones refuse the groups of calls that were taken
    /// over before now.
    pub(super) async fn settled(&self) {
        drop(self.turn.lock().await);
    }
}

/// An open call's hold on its stream id. Dropping it gives the id up.
#[derive(Debug)]
pub(super) struct Call {
    lane: Arc<Lane>,
    stream: String,
    over: Arc<watch::Sender<bool>>,
}

impl Call {
    /// Takes the stream id, ending the call that holds it; `true` when there was one.
    pub(super) fn open(lane: &Arc<Lane>, stream: &str) -> (Self, bool) {
        let over = Arc::new(watch::Sender::new(false));
        let older = locked(&lane.calls).insert(stream.to_owned(), Arc::clone(&over));
        if let Some(older) = &older {
            older.send_replace(true);
        }
        let call = Self {
            lane: Arc::clone(lane),
            stream: stream.to_owned(),
            over,
        };
        (call, older.is_some())
    }

    pub(super) fn lane(&self) -> &Arc<Lane> {
        &self.lane
    }

    pub(super) fn watch(&self) -> watch::Receiver<bool> {
        self.over.subscribe()
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        let mut calls = locked(&self.lane.calls);
        if calls
            .get(&self.stream)
            .is_some_and(|now| Arc::ptr_eq(now, &self.over))
        {
            calls.remove(&self.stream);
        }
    }
}

/// Ends when a newer call takes the stream id over, and never when the call just ends.
pub(super) async fn taken_over(mut over: watch::Receiver<bool>) {
    if over.wait_for(|over| *over).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// The error of a call that a newer one has ended.
pub(super) fn fenced(target: &IngestTarget, stream: &str, committed: Option<i64>) -> KrishivError {
    KrishivIngestFenced {
        stream_id: stream.to_owned(),
        table_name: target.quoted(),
        expected: shown_offset(committed),
        found: shown_offset(committed),
    }
    .into()
}

/// What the streams of one commit have in common.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ShareKey {
    principal: Arc<Principal>,
    conf: Vec<(String, String)>,
    schema: SchemaRef,
}

impl ShareKey {
    pub(super) fn new(session: &Session, schema: &SchemaRef) -> Self {
        Self {
            principal: Arc::clone(&session.state.principal),
            conf: session.state.conf.explicit_entries(),
            schema: Arc::clone(schema),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Clock {
    until: Instant,
    closed: bool,
}

/// The groups that go into the table together.
#[derive(Debug)]
struct Window {
    clock: watch::Sender<Clock>,
    inner: Mutex<Inner>,
}

#[derive(Debug, Default)]
struct Inner {
    /// Streams that have not handed their group in yet.
    members: usize,
    bytes: u64,
    submitted: Vec<Submission>,
    /// The commit has started: no stream joins any more.
    done: bool,
}

impl Window {
    fn new(until: Instant) -> Self {
        Self {
            clock: watch::Sender::new(Clock {
                until,
                closed: false,
            }),
            inner: Mutex::new(Inner {
                members: 1,
                ..Inner::default()
            }),
        }
    }

    /// Adds a stream, which may bring the end forward; `false` when the window has ended.
    fn join(&self, now: Instant, until: Instant) -> bool {
        let mut inner = locked(&self.inner);
        let clock = *self.clock.borrow();
        if inner.done || clock.closed || clock.until <= now {
            return false;
        }
        inner.members += 1;
        if until < clock.until {
            self.clock.send_modify(|c| c.until = until);
        }
        true
    }

    fn close(&self) {
        self.clock
            .send_if_modified(|c| !std::mem::replace(&mut c.closed, true));
    }
}

/// A stream's place in a window. Dropping it leaves the window without a group.
#[derive(Debug)]
pub(super) struct Member {
    lane: Arc<Lane>,
    window: Arc<Window>,
    executor: Arc<dyn Executor>,
    left: bool,
}

impl Member {
    /// Joins the open window of `key`, or opens one that ends `linger` from now.
    pub(super) fn join(
        lane: &Arc<Lane>,
        session: &Session,
        schema: &SchemaRef,
        linger: Duration,
    ) -> Self {
        let key = ShareKey::new(session, schema);
        let now = Instant::now();
        let until = now.checked_add(linger).unwrap_or(now);
        let mut windows = locked(&lane.windows);
        if let Some((_, window)) = windows.iter().find(|(k, _)| *k == key)
            && window.join(now, until)
        {
            return Self::of(lane, Arc::clone(window), session);
        }
        windows.retain(|(k, _)| *k != key);
        let window = Arc::new(Window::new(until));
        windows.push((key, Arc::clone(&window)));
        Self::of(lane, window, session)
    }

    /// A place in a window of its own, which no other stream joins.
    pub(super) fn alone(lane: &Arc<Lane>, session: &Session) -> Self {
        Self::of(lane, Arc::new(Window::new(Instant::now())), session)
    }

    fn of(lane: &Arc<Lane>, window: Arc<Window>, session: &Session) -> Self {
        Self {
            lane: Arc::clone(lane),
            window,
            executor: Arc::clone(&session.state.runtime.executor),
            left: false,
        }
    }

    pub(super) fn clock(&self, max_bytes: u64) -> PushClock {
        PushClock {
            seen: self.window.clock.subscribe(),
            window: Arc::clone(&self.window),
            max_bytes,
        }
    }

    /// Hands the stream's group in.
    pub(super) fn submit(mut self, group: Submission) {
        self.leave(Some(group));
    }

    fn leave(&mut self, group: Option<Submission>) {
        if std::mem::replace(&mut self.left, true) {
            return;
        }
        let submitted = {
            let mut inner = locked(&self.window.inner);
            inner.submitted.extend(group);
            inner.members = inner.members.saturating_sub(1);
            if inner.members > 0 {
                return;
            }
            inner.done = true;
            std::mem::take(&mut inner.submitted)
        };
        self.window.close();
        locked(&self.lane.windows).retain(|(_, w)| !Arc::ptr_eq(w, &self.window));
        if submitted.is_empty() {
            return;
        }
        // A task of its own: the call that hands in the last group may be cancelled, and the
        // others' rows must not go with it. Dropping the handle detaches the task.
        let lane = Arc::clone(&self.lane);
        drop(self.executor.spawn(
            WorkloadClass::Interactive,
            Box::pin(async move { commit(&lane, submitted).await }),
        ));
    }
}

impl Drop for Member {
    fn drop(&mut self) {
        self.leave(None);
    }
}

/// When the group a stream is filling ends ([`crate::PushIngest::join`]).
///
/// The streams of one commit end their groups together, so the end can move while the group
/// fills: a stream that joins with a shorter wait brings it forward, and the bytes of all of them
/// count against the limit.
#[derive(Debug, Clone)]
pub struct PushClock {
    window: Arc<Window>,
    seen: watch::Receiver<Clock>,
    max_bytes: u64,
}

impl PushClock {
    /// The time the group ends, unless [`Self::changed`] says otherwise.
    #[must_use]
    pub fn until(&self) -> Instant {
        self.seen.borrow().until
    }

    /// Whether the group has ended early: the commit is full.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.seen.borrow().closed
    }

    /// Counts `bytes` of rows into the commit, and ends it when it is full.
    pub fn add(&self, bytes: u64) {
        let full = {
            let mut inner = locked(&self.window.inner);
            inner.bytes = inner.bytes.saturating_add(bytes);
            inner.bytes >= self.max_bytes
        };
        if full {
            self.window.close();
        }
    }

    /// Waits until [`Self::until`] or [`Self::is_closed`] has changed.
    pub async fn changed(&mut self) {
        // The sender lives in the window this clock holds, so the wait never fails.
        let _changed = self.seen.changed().await;
    }
}

/// The rows a stream's group held and the table's new mark.
type Landed = Result<(u64, i64), KrishivError>;

/// One stream's group, on disk, on its way into the table.
#[derive(Debug)]
pub(super) struct Submission {
    pub(super) session: Session,
    /// The table as the caller named it, which errors name.
    pub(super) target: IngestTarget,
    /// The resolved name the groups are checked against and written to.
    pub(super) table: String,
    pub(super) stream: String,
    pub(super) schema: SchemaRef,
    /// The table's columns when the stream was opened.
    pub(super) matched: Vec<TableColumn>,
    pub(super) committed: Option<i64>,
    pub(super) last: i64,
    pub(super) rows: u64,
    pub(super) spilled: Arc<SpilledTable>,
    /// Whether a newer call has the stream id ([`Call::watch`]).
    pub(super) over: watch::Receiver<bool>,
    pub(super) record: Arc<Record>,
    pub(super) done: oneshot::Sender<Landed>,
}

impl Submission {
    /// The mark the commit moves. Access and the table are looked at again for every group: a
    /// stream is open for long.
    async fn check(&self) -> Result<IngestMark, KrishivError> {
        if *self.over.borrow() {
            return Err(fenced(&self.target, &self.stream, self.committed));
        }
        let mark = IngestMark::new(&self.stream, self.committed, self.last)?;
        let now = self.session.push_table(&self.table, &self.stream).await?;
        let quoted = self.target.quoted();
        mark.check(now.mark, &quoted)?;
        let case_sensitive = self.session.query_env().analysis.conf.case_sensitive;
        refuse_changed_columns(&quoted, &self.matched, &now.columns, case_sensitive).map_err(
            |e| {
                KrishivError::from(KrishivIngestTableChanged {
                    table_name: quoted.clone(),
                    stream_id: self.stream.clone(),
                    change: e.to_string(),
                    committed: shown_offset(self.committed),
                })
            },
        )?;
        Ok(mark)
    }

    /// Whether the table holds this group after a commit that failed with `error`.
    async fn landed(&self, error: &KrishivError) -> bool {
        // Fenced: the mark there is another call's, even when it is the same number.
        error.error_class() != ErrorClass::KrishivIngestFenced
            && matches!(
                self.session.push_table(&self.table, &self.stream).await,
                Ok(now) if now.mark == Some(self.last)
            )
    }

    fn answer(self, outcome: Result<(), KrishivError>) {
        match &outcome {
            Ok(()) => self.record.landed(self.rows, self.last),
            Err(e) => self.record.failed(e),
        }
        let landed = outcome.map(|()| (self.rows, self.last));
        // The call may be gone; the table holds its mark for the next one.
        drop(self.done.send(landed));
    }
}

/// Writes the groups of one window, and answers each of them.
async fn commit(lane: &Lane, submitted: Vec<Submission>) {
    let _turn = lane.turn.lock().await;
    // A call that has ended takes its rows with it: the client sends them again.
    let live = submitted.into_iter().filter(|s| !s.done.is_closed());
    let checked = futures::future::join_all(live.map(|s| async {
        let mark = s.check().await;
        (s, mark)
    }))
    .await;
    let (mut shared, mut alone) = (Vec::<(Submission, IngestMark)>::new(), Vec::new());
    for (group, mark) in checked {
        match mark {
            Err(e) => group.answer(Err(e)),
            // Two calls with one stream id: the second finds the mark moved.
            Ok(_) if shared.iter().any(|(s, _)| s.stream == group.stream) => alone.push(group),
            Ok(mark) => shared.push((group, mark)),
        }
    }
    if let Err(error) = write(&shared).await {
        let last_try = shared.len() == 1 || error.sql_state() == Some(UNKNOWN_OUTCOME);
        let mut failed = Vec::new();
        for (group, _) in shared {
            if group.landed(&error).await {
                group.answer(Ok(()));
            } else if last_try {
                group.answer(Err(error.clone()));
            } else {
                failed.push(group);
            }
        }
        alone.splice(0..0, failed);
    } else {
        for (group, _) in shared {
            group.answer(Ok(()));
        }
    }
    for group in alone {
        if group.done.is_closed() {
            continue;
        }
        let mark = match group.check().await {
            Ok(mark) => mark,
            Err(e) => {
                group.answer(Err(e));
                continue;
            }
        };
        let one = [(group, mark)];
        let mut outcome = write(&one).await;
        let [(group, _)] = one;
        if let Err(e) = &outcome
            && group.landed(e).await
        {
            outcome = Ok(());
        }
        group.answer(outcome);
    }
}

/// Appends every group in one commit, as the first one's session.
async fn write(groups: &[(Submission, IngestMark)]) -> Result<(), KrishivError> {
    let Some((first, _)) = groups.first() else {
        return Ok(());
    };
    let marks = IngestMarks::new(groups.iter().map(|(_, mark)| mark.clone()).collect())?;
    let tables: Vec<_> = groups.iter().map(|(s, _)| Arc::clone(&s.spilled)).collect();
    let columns = columns_of(&first.schema)?;
    let quoted = first.table.clone();
    let mut session = first.session.clone();
    // The rows were accepted before this commit, and a drain lets accepted work finish. The
    // exemption is this clone's alone.
    session.drain_exempt = true;
    first
        .session
        .on_executor(async move {
            let catalog = Arc::clone(&session.state.catalog);
            let append = async {
                let mut frames = tables.into_iter().map(|table| {
                    let (hidden, entry) = catalog.put_hidden_provider(columns.clone(), table);
                    session.hidden_frame(&hidden, entry, &columns)
                });
                let first = frames
                    .next()
                    .ok_or_else(|| internal("a push ingest commit without a group".to_owned()))?;
                let rest: Vec<_> = frames.collect();
                first
                    .union_all_of(&rest)
                    .write_to_table(&quoted)
                    .option(INGEST_MARK_OPTION, &marks.to_string())
                    .append()
                    .await
            };
            // The hidden tables go when the write ends, written or not.
            Swept::new(Arc::clone(&catalog), append).await
        })
        .await
}

#[cfg(test)]
#[path = "push_group_tests.rs"]
mod tests;
