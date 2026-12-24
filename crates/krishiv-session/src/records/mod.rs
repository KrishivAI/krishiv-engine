// SPDX-License-Identifier: Apache-2.0
//! The runtime's record store (release 0.4 B3): the event sink behind `system.query_history`.
//!
//! Rows come only from the query event bus, on the sink's own thread, so a statement never waits for the store and a
//! row shows a moment after its statement ended. The store keeps the newest rows within a count and a byte bound. It
//! never holds a credential, a literal (the bus masks the text), an error message, a config value or a result.

pub(crate) mod query_history;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use crate::events::{EngineEvent, EventKindTag, EventSink, QueryEvent, QueryEventKind, QueryRef};
use query_history::HistoryRow;

/// The most rows a table keeps in memory.
const MAX_ROWS: usize = 10_000;
/// The most bytes the store keeps, over ended statements and live ones.
const MAX_BYTES: usize = 64 << 20;

/// What names a statement. The owner is part of it because a Spark Connect client chooses its session and operation
/// ids: without it one principal could replace another's row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    owner: String,
    session_id: String,
    query_id: String,
}

impl Key {
    fn of(q: &QueryRef) -> Self {
        Self {
            owner: q.owner.clone(),
            session_id: q.session_id.clone(),
            query_id: q.query_id.clone(),
        }
    }

    fn heap_bytes(&self) -> usize {
        self.owner.len() + self.session_id.len() + self.query_id.len()
    }
}

/// What the events before the end said about a live statement.
#[derive(Debug)]
struct Live {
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
}

/// The sink that keeps the rows of `system.query_history`.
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
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .history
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
            QueryEventKind::Queued | QueryEventKind::Progress(_) => {}
        }
        self.trim(state);
    }

    /// Drops the oldest entries past the bounds: ended statements first, then what is known of live ones.
    fn trim(&self, state: &mut State) {
        while state.history.rows.len() > self.max_rows {
            state.history.remove_oldest();
        }
        while state.live.rows.len() > self.max_rows {
            state.live.remove_oldest();
        }
        while state.history.bytes + state.live.bytes > self.max_bytes {
            if state.history.remove_oldest().is_none() && state.live.remove_oldest().is_none() {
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
        !matches!(kind, EventKindTag::Queued | EventKindTag::Progress)
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        for event in batch {
            let EngineEvent::Query(event) = event.as_ref();
            self.apply(&mut state, event);
        }
    }
}

#[cfg(test)]
mod tests;
