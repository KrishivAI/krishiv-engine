// SPDX-License-Identifier: Apache-2.0
//! The runtime's record store (release 0.4 B3): the event sink behind `system.query_history` and
//! `system.usage`.
//!
//! Rows come only from the query event bus, on the sink's own thread, so a statement never waits for the store and a
//! row shows a moment after its statement ended. The store keeps the newest rows within a count and a byte bound. It
//! never holds a credential, a literal (the bus masks the text), an error message, a config value or a result.

pub(crate) mod query_history;
pub(crate) mod usage;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{ArrayRef, TimestampMicrosecondArray};

use crate::events::{
    EngineEvent, EventKindTag, EventSink, QueryEvent, QueryEventKind, QueryRef, UsageRecord,
};
use query_history::HistoryRow;
use usage::UsageRow;

/// The most rows a table keeps in memory.
const MAX_ROWS: usize = 10_000;
/// The most bytes the store keeps, over its tables and what is known of live statements.
const MAX_BYTES: usize = 64 << 20;

/// A timestamp column of milliseconds since the epoch.
fn times(ms: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    let micros = ms.map(|v| v.map(|v| v.saturating_mul(1000)));
    Arc::new(TimestampMicrosecondArray::from_iter(micros).with_timezone("UTC"))
}

/// What names a statement, or one worker's part of it. The owner is in it because a Spark Connect client chooses its
/// session and operation ids: without the owner one principal could replace another's row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    owner: String,
    session_id: String,
    query_id: String,
    /// Set for a usage record a worker sent.
    worker_id: Option<String>,
}

impl Key {
    fn of(q: &QueryRef) -> Self {
        Self {
            owner: q.owner.clone(),
            session_id: q.session_id.clone(),
            query_id: q.query_id.clone(),
            worker_id: None,
        }
    }

    fn heap_bytes(&self) -> usize {
        let worker = self.worker_id.as_ref().map_or(0, String::len);
        self.owner.len() + self.session_id.len() + self.query_id.len() + worker
    }
}

/// What the events before the end said about a live statement.
#[derive(Debug)]
struct Live {
    /// The execution's number in [`UsageRow`].
    execution: u64,
    statement_class: Option<String>,
    text: Option<String>,
    submitted_ms: i64,
    started: bool,
}

/// Entries in the order they came, with an index from a statement to its newest entry.
#[derive(Debug)]
struct Table<V> {
    rows: BTreeMap<u64, (Key, V, usize)>,
    newest: HashMap<Key, u64>,
    next: u64,
    bytes: usize,
}

impl<V> Default for Table<V> {
    fn default() -> Self {
        Self {
            rows: BTreeMap::new(),
            newest: HashMap::new(),
            next: 0,
            bytes: 0,
        }
    }
}

impl<V> Table<V> {
    /// Adds `value` as the newest entry; `heap` is what it holds outside itself.
    fn add(&mut self, key: Key, value: V, heap: usize) {
        // The key is held twice: in the entry and in the index.
        let size = size_of::<(u64, Key, V, usize)>() + size_of::<(Key, u64)>();
        let size = size + 2 * key.heap_bytes() + heap;
        let id = self.next;
        self.next += 1;
        self.bytes += size;
        self.newest.insert(key.clone(), id);
        self.rows.insert(id, (key, value, size));
    }

    fn newest(&self, key: &Key) -> Option<&V> {
        let id = self.newest.get(key)?;
        self.rows.get(id).map(|(_, v, _)| v)
    }

    fn newest_mut(&mut self, key: &Key) -> Option<&mut V> {
        let id = self.newest.get(key)?;
        self.rows.get_mut(id).map(|(_, v, _)| v)
    }

    fn remove_newest(&mut self, key: &Key) -> Option<V> {
        let id = *self.newest.get(key)?;
        self.remove(id)
    }

    fn remove_oldest(&mut self) -> Option<V> {
        let id = *self.rows.first_key_value()?.0;
        self.remove(id)
    }

    fn remove(&mut self, id: u64) -> Option<V> {
        let (key, value, size) = self.rows.remove(&id)?;
        self.bytes = self.bytes.saturating_sub(size);
        // An older entry of a reused id is not the one the index names.
        if self.newest.get(&key) == Some(&id) {
            self.newest.remove(&key);
        }
        Some(value)
    }
}

#[derive(Debug, Default)]
struct State {
    live: Table<Live>,
    history: Table<Arc<HistoryRow>>,
    usage: Table<Arc<UsageRow>>,
    /// The number of the next execution.
    executions: u64,
}

impl State {
    fn next_execution(&mut self) -> u64 {
        let id = self.executions;
        self.executions += 1;
        id
    }

    /// Keeps `record`. Call it while the statement's live entry is still there.
    fn add_usage(&mut self, query: &QueryRef, record: &UsageRecord) {
        let statement = Key::of(query);
        let live = self.live.newest(&statement).map(|l| l.execution);
        let key = Key {
            worker_id: record.record_id.worker_id.clone(),
            ..statement
        };
        // Without a live entry the record is late or its submitted event was dropped: the start tells which.
        let known = live.or_else(|| {
            let previous = self.usage.newest(&key)?;
            (previous.record.window_start_ms == record.window_start_ms)
                .then_some(previous.execution)
        });
        let execution = known.unwrap_or_else(|| self.next_execution());
        let row = UsageRow::new(execution, query, record);
        if self.usage.newest(&key).is_some_and(|p| p.replaced_by(&row)) {
            self.usage.remove_newest(&key);
        }
        let heap = row.heap_bytes();
        self.usage.add(key, Arc::new(row), heap);
    }

    fn bytes(&self) -> usize {
        self.live.bytes + self.history.bytes + self.usage.bytes
    }
}

/// The sink that keeps the rows of `system.query_history` and `system.usage`.
#[derive(Debug)]
pub(crate) struct RecordStore {
    state: Mutex<State>,
    max_rows: usize,
    max_bytes: usize,
}

impl Default for RecordStore {
    fn default() -> Self {
        Self::with_bounds(MAX_ROWS, MAX_BYTES)
    }
}

impl RecordStore {
    fn with_bounds(max_rows: usize, max_bytes: usize) -> Self {
        Self {
            state: Mutex::default(),
            max_rows,
            max_bytes,
        }
    }

    /// The rows of `system.query_history`, oldest first: those of `owner` (an ownership key), or every row for `None`.
    pub(crate) fn history(&self, owner: Option<&str>) -> Vec<Arc<HistoryRow>> {
        self.read(owner, |state| &state.history)
    }

    /// The rows of `system.usage`, oldest first, for the same `owner`.
    pub(crate) fn usage(&self, owner: Option<&str>) -> Vec<Arc<UsageRow>> {
        self.read(owner, |state| &state.usage)
    }

    fn read<T>(&self, owner: Option<&str>, table: fn(&State) -> &Table<Arc<T>>) -> Vec<Arc<T>> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        table(&state)
            .rows
            .values()
            .filter(|(key, _, _)| owner.is_none_or(|o| o == key.owner))
            .map(|(_, row, _)| Arc::clone(row))
            .collect()
    }

    fn apply(&self, state: &mut State, event: &QueryEvent) {
        let key = Key::of(&event.query);
        match &event.kind {
            QueryEventKind::Submitted {
                statement_class,
                text,
            } => {
                let live = Live {
                    execution: state.next_execution(),
                    statement_class: statement_class.clone(),
                    text: text.clone(),
                    submitted_ms: event.emitted_at_ms,
                    started: false,
                };
                let len = |s: &Option<String>| s.as_ref().map_or(0, String::len);
                let heap = len(&live.statement_class) + len(&live.text);
                state.live.remove_newest(&key);
                state.live.add(key, live, heap);
            }
            QueryEventKind::Started { .. } => {
                if let Some(live) = state.live.newest_mut(&key) {
                    live.started = true;
                }
            }
            QueryEventKind::Finished(_) | QueryEventKind::Cancelled { .. } => {
                if let QueryEventKind::Finished(f) = &event.kind {
                    state.add_usage(&event.query, &f.usage);
                } else if let QueryEventKind::Cancelled { usage, .. } = &event.kind {
                    state.add_usage(&event.query, usage);
                }
                let live = state.live.remove_newest(&key);
                let submitted = live.is_some();
                let previous = state.history.newest(&key);
                let Some(row) = HistoryRow::ended(event, live, previous.map(AsRef::as_ref)) else {
                    return;
                };
                // The outcome of an execution can change after it ended; a later execution under the same id is
                // another row.
                if !submitted && previous.is_some_and(|p| p.same_execution(&row)) {
                    state.history.remove_newest(&key);
                }
                let heap = row.heap_bytes();
                state.history.add(key, Arc::new(row), heap);
            }
            QueryEventKind::Progress(usage) => state.add_usage(&event.query, usage),
            QueryEventKind::Queued => {}
        }
        self.trim(state);
    }

    /// Drops the oldest entries past the bounds. For the byte bound the larger table gives first, and what is known of
    /// live statements goes last.
    fn trim(&self, state: &mut State) {
        while state.history.rows.len() > self.max_rows {
            state.history.remove_oldest();
        }
        while state.usage.rows.len() > self.max_rows {
            state.usage.remove_oldest();
        }
        while state.live.rows.len() > self.max_rows {
            state.live.remove_oldest();
        }
        while state.bytes() > self.max_bytes {
            // The larger one is empty only when both are.
            let removed = if state.usage.bytes > state.history.bytes {
                state.usage.remove_oldest().is_some()
            } else {
                state.history.remove_oldest().is_some()
            };
            if !removed && state.live.remove_oldest().is_none() {
                break;
            }
        }
    }
}

impl EventSink for RecordStore {
    fn name(&self) -> &'static str {
        "records"
    }

    fn accept(&self, kind: EventKindTag) -> bool {
        matches!(
            kind,
            EventKindTag::Submitted
                | EventKindTag::Started
                | EventKindTag::Progress
                | EventKindTag::Finished
                | EventKindTag::Cancelled
        )
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        for event in batch {
            if let EngineEvent::Query(event) = event.as_ref() {
                self.apply(&mut state, event);
            }
        }
    }
}

#[cfg(test)]
mod tests;
