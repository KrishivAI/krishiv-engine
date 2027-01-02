// SPDX-License-Identifier: Apache-2.0
//! `system.ai.calls`: one row per request the AI functions sent, and one per input batch whose answers the log of
//! answers held. The rows live in memory, bounded, for all sessions of a runtime. A row holds no input, no answer
//! and no option of the call; its error text is the one the provider layer has already cleaned of credentials.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use krishiv_exec::ai_eval::{CallRecord, CallSink};

use crate::history::QueryHistory;
use crate::system::Sources;

/// Most rows of all principals together.
const CAPACITY: usize = 10_000;

/// Most bytes of an error text a row keeps.
const MAX_ERROR: usize = 1024;

/// One row of `system.ai.calls`.
#[derive(Clone, Debug)]
pub(crate) struct CallRow {
    /// The `system.queries` row of the query, `None` for a run that has none.
    query_id: Option<String>,
    principal: String,
    function: &'static str,
    model: Arc<str>,
    provider: Arc<str>,
    template_version: u32,
    started_us: i64,
    latency_ms: i64,
    rows: i64,
    tokens_in: Option<i64>,
    tokens_out: Option<i64>,
    cached: bool,
    cost: Option<f64>,
    error: Option<String>,
}

/// The remembered calls of one runtime. The lock is held only to push or copy.
#[derive(Debug)]
pub(crate) struct AiCalls {
    held: Mutex<Held>,
    capacity: usize,
}

/// The rows of each principal, oldest first, numbered in the order they came.
#[derive(Debug, Default)]
struct Held {
    by_owner: HashMap<String, VecDeque<(u64, CallRow)>>,
    total: usize,
    next: u64,
}

impl Default for AiCalls {
    fn default() -> Self {
        Self::new(CAPACITY)
    }
}

impl AiCalls {
    fn new(capacity: usize) -> Self {
        Self {
            held: Mutex::default(),
            capacity: capacity.max(1),
        }
    }

    /// Keeps `row`. A full store gives up the oldest row of the principal that holds the most, so one principal's
    /// calls cannot push out the few of another.
    fn push(&self, owner: &str, row: CallRow) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let number = held.next;
        held.next += 1;
        if let Some(rows) = held.by_owner.get_mut(owner) {
            rows.push_back((number, row));
        } else {
            held.by_owner
                .insert(owner.to_owned(), VecDeque::from([(number, row)]));
        }
        held.total += 1;
        if held.total > self.capacity
            && let Some(rows) = held.by_owner.values_mut().max_by_key(|rows| rows.len())
        {
            rows.pop_front();
            held.total -= 1;
            held.by_owner.retain(|_, rows| !rows.is_empty());
        }
    }

    /// The rows of `owner`, or of every principal for `None`, in the order the calls ended.
    pub(crate) fn snapshot(&self, owner: Option<&str>) -> Vec<CallRow> {
        let mut rows: Vec<(u64, CallRow)> = {
            let held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
            match owner {
                Some(owner) => held
                    .by_owner
                    .get(owner)
                    .into_iter()
                    .flatten()
                    .cloned()
                    .collect(),
                None => held.by_owner.values().flatten().cloned().collect(),
            }
        };
        rows.sort_unstable_by_key(|(number, _)| *number);
        rows.into_iter().map(|(_, row)| row).collect()
    }
}

/// Files the calls of one query under its principal.
#[derive(Debug)]
pub(crate) struct QueryCalls {
    pub(crate) history: Arc<QueryHistory>,
    pub(crate) principal: String,
    pub(crate) owner: String,
    /// The query's `system.queries` id, set once the query is listed.
    pub(crate) query: Arc<Mutex<Option<String>>>,
}

impl CallSink for QueryCalls {
    fn record(&self, record: CallRecord) {
        let query_id = self
            .query
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let row = CallRow {
            query_id,
            principal: self.principal.clone(),
            function: record.function,
            model: record.model,
            provider: record.provider,
            template_version: record.template_version,
            started_us: micros(record.started),
            latency_ms: long(record.latency.as_millis()),
            rows: long(record.rows),
            tokens_in: record.tokens_in.map(long),
            tokens_out: record.tokens_out.map(long),
            cached: record.cached,
            cost: record.cost.map(krishiv_common::token_price::Cost::to_f64),
            error: record.error.map(bounded),
        };
        self.history.ai_calls().push(&self.owner, row);
    }
}

/// `value` as a `BIGINT`, the largest one when it does not fit.
fn long(value: impl TryInto<i64>) -> i64 {
    value.try_into().unwrap_or(i64::MAX)
}

fn micros(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |since| long(since.as_micros()))
}

/// `text` cut to [`MAX_ERROR`] bytes at a character boundary.
fn bounded(mut text: String) -> String {
    if text.len() > MAX_ERROR {
        text.truncate(text.floor_char_boundary(MAX_ERROR));
        text.shrink_to_fit();
    }
    text
}

/// The rows the reader may see: its principal's, or all with `MONITOR`.
pub(crate) fn columns(sources: &Sources) -> Vec<ArrayRef> {
    arrays(&sources.queries.ai_calls(sources.monitor.sees_all()))
}

/// The columns in the order of the table's layout.
fn arrays(rows: &[CallRow]) -> Vec<ArrayRef> {
    vec![
        Arc::new(StringArray::from_iter(
            rows.iter().map(|r| r.query_id.as_deref()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.principal.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.function),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.model.as_ref()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.provider.as_ref()),
        )),
        Arc::new(Int32Array::from_iter_values(
            rows.iter()
                .map(|r| i32::try_from(r.template_version).unwrap_or(i32::MAX)),
        )),
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.started_us))
                .with_timezone("UTC"),
        ),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.latency_ms),
        )),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.rows))),
        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.tokens_in))),
        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.tokens_out))),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.cached)))),
        Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.cost))),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|r| r.error.as_deref()),
        )),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(principal: &str, rows: i64) -> CallRow {
        CallRow {
            query_id: None,
            principal: principal.to_owned(),
            function: "ai_query",
            model: "m".into(),
            provider: "p".into(),
            template_version: 1,
            started_us: 0,
            latency_ms: 1,
            rows,
            tokens_in: Some(3),
            tokens_out: None,
            cached: false,
            cost: None,
            error: None,
        }
    }

    fn seen(calls: &AiCalls, owner: Option<&str>) -> Vec<(String, i64)> {
        let rows = calls.snapshot(owner);
        rows.into_iter().map(|r| (r.principal, r.rows)).collect()
    }

    #[test]
    fn a_principal_sees_only_its_own_calls() {
        let calls = AiCalls::default();
        calls.push("a", row("a", 1));
        calls.push("b", row("b", 2));
        calls.push("a", row("a", 3));
        assert_eq!(seen(&calls, Some("a")), [("a".into(), 1), ("a".into(), 3)]);
        assert_eq!(seen(&calls, Some("b")), [("b".into(), 2)]);
        assert_eq!(seen(&calls, Some("c")), []);
        let all = [("a".into(), 1), ("b".into(), 2), ("a".into(), 3)];
        assert_eq!(seen(&calls, None), all);
    }

    #[test]
    fn a_busy_principal_pushes_out_its_own_calls_first() {
        let calls = AiCalls::new(4);
        calls.push("quiet", row("quiet", 0));
        for n in 1..=9 {
            calls.push("busy", row("busy", n));
        }
        assert_eq!(seen(&calls, Some("quiet")), [("quiet".into(), 0)]);
        let busy = [("busy".into(), 7), ("busy".into(), 8), ("busy".into(), 9)];
        assert_eq!(seen(&calls, Some("busy")), busy);
    }

    #[test]
    fn a_long_error_is_cut_at_a_character() {
        let text = format!("{}é", "x".repeat(MAX_ERROR - 1));
        assert_eq!(bounded(text), "x".repeat(MAX_ERROR - 1));
        assert_eq!(bounded("short é".to_owned()), "short é");
    }

    #[test]
    fn the_columns_match_the_layout() {
        let columns = crate::system::ai_calls_columns();
        assert_eq!(arrays(&[row("a", 1)]).len(), columns.len());
    }
}
