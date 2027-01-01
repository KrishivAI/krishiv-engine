// SPDX-License-Identifier: Apache-2.0
//! The runtime's push ingest calls (P4a `ingest-api`), behind `system.ingest_streams`: one row
//! per call, open or among the last ones that ended, so a refused stream can still be looked at.
//!
//! The call and its groups write the figures; the registry keeps them, bounded, and shows them.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_array::{ArrayRef, TimestampMicrosecondArray};
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::Principal;

use crate::sessions::owner_key;
use crate::system::{Kind, Sources, long, now_ms, text};

/// Calls the registry remembers; past it the oldest ended one goes. Open calls are never dropped.
const MAX_CALLS: usize = 1000;

/// Bytes kept of a table name and of an error message. A refused call is listed under the name its
/// client sent, which can be as long as a message of the client may be.
const MAX_TEXT: usize = 2048;

/// `text`, cut to [`MAX_TEXT`] bytes and an ellipsis.
fn bounded(text: String) -> String {
    if text.len() <= MAX_TEXT {
        return text;
    }
    let cut = text.get(..text.floor_char_boundary(MAX_TEXT));
    // A new string: the long one's memory is released.
    format!("{}...", cut.unwrap_or_default())
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What changes while a call runs.
#[derive(Debug, Clone, Default)]
struct Figures {
    committed: Option<i64>,
    rows: i64,
    bytes: i64,
    commits: i64,
    last_commit_ms: Option<i64>,
    /// Bytes of the group that is not committed yet, and when its first row came.
    staged_bytes: i64,
    staged_ms: Option<i64>,
    ended_ms: Option<i64>,
    /// The class and the message of the error that ended the call.
    error: Option<(&'static str, String)>,
}

impl Figures {
    fn state(&self) -> &'static str {
        match (&self.error, self.ended_ms) {
            (Some(_), _) => "failed",
            (None, Some(_)) => "closed",
            (None, None) => "open",
        }
    }
}

/// One call.
#[derive(Debug)]
pub(crate) struct Record {
    table: String,
    stream: String,
    principal: String,
    owner: String,
    opened_ms: i64,
    figures: Mutex<Figures>,
}

impl Record {
    /// The call continues after `committed`.
    pub(crate) fn opened(&self, committed: Option<i64>) {
        locked(&self.figures).committed = committed;
    }

    /// A batch of the next group came.
    pub(crate) fn staged(&self, rows: usize, bytes: usize) {
        if rows == 0 {
            return;
        }
        let mut f = locked(&self.figures);
        f.staged_ms.get_or_insert_with(now_ms);
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        f.staged_bytes = f.staged_bytes.saturating_add(bytes);
    }

    /// The group up to offset `last` is in the table. This can come after the call has ended.
    pub(crate) fn landed(&self, rows: u64, last: i64) {
        let mut f = locked(&self.figures);
        let bytes = std::mem::take(&mut f.staged_bytes);
        f.staged_ms = None;
        f.committed = Some(last);
        f.rows = f
            .rows
            .saturating_add(i64::try_from(rows).unwrap_or(i64::MAX));
        f.bytes = f.bytes.saturating_add(bytes);
        f.commits += 1;
        f.last_commit_ms = Some(now_ms());
    }

    /// `error` ended the call; the first error stays.
    pub(crate) fn failed(&self, error: &KrishivError) {
        let mut f = locked(&self.figures);
        if f.error.is_none() {
            // The stream's owner reads this: no more than a client is told.
            let told = bounded(error.for_client().error().to_string());
            f.error = Some((error.error_class().name(), told));
        }
        f.ended_ms.get_or_insert_with(now_ms);
    }
}

/// An open call's entry. Dropping it ends the call in the listing.
#[derive(Debug)]
pub(crate) struct Listed(Arc<Record>);

impl Listed {
    pub(crate) fn record(&self) -> &Arc<Record> {
        &self.0
    }
}

impl Drop for Listed {
    fn drop(&mut self) {
        locked(&self.0.figures).ended_ms.get_or_insert_with(now_ms);
    }
}

/// The calls of a runtime, in the order they were opened.
#[derive(Debug, Default)]
pub(crate) struct IngestStreams {
    calls: Mutex<(u64, BTreeMap<u64, Arc<Record>>)>,
}

impl IngestStreams {
    /// Lists a new call of `principal` for `table` (its quoted name).
    pub(crate) fn open(&self, principal: &Principal, table: String, stream: &str) -> Listed {
        let record = Arc::new(Record {
            table: bounded(table),
            stream: stream.to_owned(),
            principal: principal.name.clone(),
            owner: owner_key(principal),
            opened_ms: now_ms(),
            figures: Mutex::default(),
        });
        let mut calls = locked(&self.calls);
        let (next, rows) = &mut *calls;
        while rows.len() >= MAX_CALLS {
            let ended = |r: &Record| locked(&r.figures).ended_ms.is_some();
            let oldest = rows.iter().find(|(_, r)| ended(r)).map(|(id, _)| *id);
            let Some(id) = oldest else { break };
            rows.remove(&id);
        }
        rows.insert(*next, Arc::clone(&record));
        *next += 1;
        Listed(record)
    }

    fn snapshot(&self) -> Vec<Arc<Record>> {
        locked(&self.calls).1.values().cloned().collect()
    }
}

/// A call and its figures at one moment.
type Row = (Arc<Record>, Figures);

/// The values of `system.ingest_streams`: the reader's own calls, or all with `MONITOR`.
pub(crate) fn columns(sources: &Sources) -> Vec<ArrayRef> {
    let all = sources.monitor.sees_all();
    let me = sources.monitor.owner();
    let rows: Vec<Row> = sources
        .sessions
        .ingest_streams
        .snapshot()
        .into_iter()
        .filter(|r| all || r.owner == me)
        .map(|r| {
            let figures = locked(&r.figures).clone();
            (r, figures)
        })
        .collect();
    let time = |f: &dyn Fn(&Row) -> Option<i64>| -> ArrayRef {
        Arc::new(
            TimestampMicrosecondArray::from_iter(
                rows.iter().map(|r| f(r).map(|m| m.saturating_mul(1000))),
            )
            .with_timezone("UTC"),
        )
    };
    vec![
        text(rows.iter().map(|(r, _)| Some(r.table.as_str()))),
        text(rows.iter().map(|(r, _)| Some(r.stream.as_str()))),
        text(rows.iter().map(|(r, _)| Some(r.principal.as_str()))),
        text(rows.iter().map(|(_, f)| Some(f.state()))),
        time(&|(r, _)| Some(r.opened_ms)),
        time(&|(_, f)| f.ended_ms),
        long(rows.iter().map(|(_, f)| f.committed)),
        long(rows.iter().map(|(_, f)| Some(f.rows))),
        long(rows.iter().map(|(_, f)| Some(f.bytes))),
        long(rows.iter().map(|(_, f)| Some(f.commits))),
        time(&|(_, f)| f.last_commit_ms),
        // The rows of a call that ended are gone; the client sends them again.
        time(&|(_, f)| f.staged_ms.filter(|_| f.ended_ms.is_none())),
        text(rows.iter().map(|(_, f)| f.error.as_ref().map(|e| e.0))),
        text(
            rows.iter()
                .map(|(_, f)| f.error.as_ref().map(|e| e.1.as_str())),
        ),
    ]
}

/// The columns of `system.ingest_streams`: `(name, kind, nullable)`.
pub(crate) fn layout() -> Vec<(&'static str, Kind, bool)> {
    use Kind::{Long, Text, Time};
    vec![
        ("table_name", Text, false),
        ("stream_id", Text, false),
        ("principal", Text, false),
        ("state", Text, false),
        ("opened_at", Time, false),
        ("ended_at", Time, true),
        ("committed_offset", Long, true),
        ("rows", Long, false),
        ("bytes", Long, false),
        ("commits", Long, false),
        ("last_commit_at", Time, true),
        ("oldest_uncommitted_at", Time, true),
        ("error_class", Text, true),
        ("error_message", Text, true),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_name_or_message_is_cut() {
        let (calls, me) = (IngestStreams::default(), Principal::local_user());
        // Three bytes each: the limit falls inside one.
        let long = "\u{20ac}".repeat(100_000);
        let call = calls.open(&me, long.clone(), "s");
        let refused = krishiv_common::error::KrishivIngestInvalidMessage {
            stream_id: "s".to_owned(),
            reason: long,
        };
        call.record().failed(&refused.into());
        let kept = calls.snapshot().pop().unwrap();
        let (_, message) = locked(&kept.figures).error.clone().unwrap();
        for text in [&kept.table, &message] {
            assert!(text.len() <= MAX_TEXT + 3, "{}", text.len());
            assert!(text.ends_with("..."));
        }
        assert_eq!(calls.open(&me, "t".to_owned(), "s").record().table, "t");
    }

    #[test]
    fn only_ended_calls_are_forgotten() {
        let (calls, me) = (IngestStreams::default(), Principal::local_user());
        let open = |i: usize| calls.open(&me, "t".to_owned(), &format!("s{i}"));
        let first = open(0);
        drop(open(1));
        let _live: Vec<Listed> = (2..MAX_CALLS).map(open).collect();
        let names = || -> Vec<String> {
            let all = calls.snapshot();
            all.iter().take(2).map(|r| r.stream.clone()).collect()
        };
        assert_eq!(names(), ["s0", "s1"]);
        let _more = open(MAX_CALLS);
        assert_eq!(names(), ["s0", "s2"]);
        // Nothing has ended: the listing grows rather than hide an open call.
        let _again = open(MAX_CALLS + 1);
        assert_eq!(calls.snapshot().len(), MAX_CALLS + 1);
        // The excess goes once enough calls have ended.
        drop(first);
        drop(_live);
        drop(_again);
        let _next = open(MAX_CALLS + 2);
        assert_eq!(calls.snapshot().len(), MAX_CALLS);
    }
}
