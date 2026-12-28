// SPDX-License-Identifier: Apache-2.0
//! `system.query_history`: one row per ended statement.

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray};

use super::{Live, times};
use crate::events::{QueryEvent, QueryEventKind, UsageRecord};
use crate::system::{Kind, Sources, labels_column, long, no_objects, text};

/// One ended statement.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct HistoryRow {
    pub(crate) compute_id: String,
    pub(crate) session_id: String,
    pub(crate) query_id: String,
    pub(crate) principal: String,
    pub(crate) delegated_by: Option<String>,
    pub(crate) actor: Option<String>,
    pub(crate) trace_id: Option<String>,
    pub(crate) tags: Vec<(String, String)>,
    pub(crate) statement_class: Option<String>,
    /// Masked and cut by the event bus.
    pub(crate) statement_text: Option<String>,
    /// `finished`, `failed`, `denied` or `cancelled`.
    pub(crate) outcome: String,
    pub(crate) error_class: Option<String>,
    pub(crate) cancel_reason: Option<String>,
    pub(crate) submitted_ms: i64,
    pub(crate) started_ms: Option<i64>,
    pub(crate) ended_ms: i64,
    /// `usage.window_start_ms`: fixed for one execution, so it tells a corrected outcome from a reused id.
    window_start_ms: i64,
    pub(crate) queued_ns: Option<i64>,
    pub(crate) planning_ns: Option<i64>,
    pub(crate) wall_ns: Option<i64>,
    pub(crate) cpu_ns: Option<i64>,
    pub(crate) rows_read: Option<i64>,
    pub(crate) bytes_scanned: Option<i64>,
    pub(crate) rows_written: Option<i64>,
    pub(crate) bytes_written: Option<i64>,
    pub(crate) result_cache_hit: bool,
}

impl HistoryRow {
    /// The row of the terminal event `event`; `None` for any other event. `live` is what the statement's earlier events
    /// said. Without it `previous`, the newest row under the same id, supplies it when it is the same execution;
    /// failing both, the submitted event was dropped: the text is NULL and the submit time is the end time.
    pub(super) fn ended(
        event: &QueryEvent,
        live: Option<Live>,
        previous: Option<&Self>,
    ) -> Option<Self> {
        let (outcome, usage, class, error_class, cancel_reason): (&str, &UsageRecord, _, _, _) =
            match &event.kind {
                QueryEventKind::Finished(f) => (
                    f.state.as_str(),
                    &f.usage,
                    f.statement_class.clone(),
                    f.error_class.clone(),
                    None,
                ),
                QueryEventKind::Cancelled { reason, usage, .. } => (
                    "cancelled",
                    usage,
                    usage.statement_class.clone(),
                    None,
                    reason.clone(),
                ),
                _ => return None,
            };
        let q = &event.query;
        let mut row = Self {
            compute_id: q.compute_id.clone(),
            session_id: q.session_id.clone(),
            query_id: q.query_id.clone(),
            principal: q.principal.clone(),
            delegated_by: q.delegated_by.clone(),
            actor: q.actor.clone(),
            trace_id: q.trace_id.clone(),
            tags: q.tags.clone(),
            statement_class: class,
            statement_text: None,
            outcome: outcome.to_owned(),
            error_class,
            cancel_reason,
            submitted_ms: usage.window_end_ms,
            started_ms: None,
            ended_ms: usage.window_end_ms,
            window_start_ms: usage.window_start_ms,
            queued_ns: usage.queued_ns,
            planning_ns: usage.planning_ns,
            wall_ns: usage.wall_ns,
            cpu_ns: usage.cpu_ns,
            rows_read: usage.rows_read,
            bytes_scanned: usage.bytes_scanned,
            rows_written: usage.rows_written,
            bytes_written: usage.bytes_written,
            result_cache_hit: usage.result_cache_hit,
        };
        if let Some(live) = live {
            row.statement_class = row.statement_class.or(live.statement_class);
            row.statement_text = live.text;
            row.submitted_ms = live.submitted_ms;
            row.started_ms = live.started.then_some(usage.window_start_ms);
        } else if let Some(p) = previous.filter(|p| p.same_execution(&row)) {
            row.statement_class = row.statement_class.or_else(|| p.statement_class.clone());
            row.statement_text.clone_from(&p.statement_text);
            row.submitted_ms = p.submitted_ms;
            row.started_ms = p.started_ms;
        }
        Some(row)
    }

    /// Whether `later`, a row under the same id whose statement was not submitted again, is about the same
    /// execution of it.
    pub(super) fn same_execution(&self, later: &Self) -> bool {
        self.window_start_ms == later.window_start_ms
    }

    /// The bytes the row holds outside itself.
    pub(super) fn heap_bytes(&self) -> usize {
        let opt = |s: &Option<String>| s.as_ref().map_or(0, String::len);
        self.compute_id.len()
            + self.session_id.len()
            + self.query_id.len()
            + self.principal.len()
            + self.outcome.len()
            + opt(&self.delegated_by)
            + opt(&self.actor)
            + opt(&self.trace_id)
            + opt(&self.statement_class)
            + opt(&self.statement_text)
            + opt(&self.error_class)
            + opt(&self.cancel_reason)
            + self
                .tags
                .iter()
                .map(|(k, v)| size_of::<(String, String)>() + k.len() + v.len())
                .sum::<usize>()
    }
}

/// The columns of `system.query_history`: `(name, kind, nullable)`. New columns go at the end.
pub(crate) fn layout() -> Vec<(&'static str, Kind, bool)> {
    use Kind::{Flag, Labels, Long, Objects, Text, Time};
    vec![
        ("compute_id", Text, false),
        ("session_id", Text, false),
        ("query_id", Text, false),
        ("principal", Text, false),
        ("delegated_by", Text, true),
        ("actor", Text, true),
        ("trace_id", Text, true),
        ("tags", Labels, false),
        ("statement_class", Text, true),
        ("statement_text", Text, true),
        ("outcome", Text, false),
        ("error_class", Text, true),
        ("cancel_reason", Text, true),
        ("submitted_at", Time, false),
        ("started_at", Time, true),
        ("ended_at", Time, false),
        ("queued_ns", Long, true),
        ("planning_ns", Long, true),
        ("wall_ns", Long, true),
        ("cpu_ns", Long, true),
        ("rows_read", Long, true),
        ("bytes_scanned", Long, true),
        ("rows_written", Long, true),
        ("bytes_written", Long, true),
        ("result_cache_hit", Flag, false),
        ("reads", Objects, true),
        ("writes", Objects, true),
    ]
}

/// The rows of `system.query_history` the query's principal sees, as the columns of [`layout`].
pub(crate) fn columns(sources: &Sources) -> Vec<ArrayRef> {
    let owner = (!sources.monitor.sees_all()).then(|| sources.monitor.owner());
    let rows = sources.records.history(owner.as_deref());
    let s = |f: fn(&HistoryRow) -> Option<&str>| text(rows.iter().map(|r| f(r)));
    let n = |f: fn(&HistoryRow) -> Option<i64>| long(rows.iter().map(|r| f(r)));
    let t = |f: fn(&HistoryRow) -> Option<i64>| times(rows.iter().map(|r| f(r)));
    vec![
        s(|r| Some(&r.compute_id)),
        s(|r| Some(&r.session_id)),
        s(|r| Some(&r.query_id)),
        s(|r| Some(&r.principal)),
        s(|r| r.delegated_by.as_deref()),
        s(|r| r.actor.as_deref()),
        s(|r| r.trace_id.as_deref()),
        labels_column(&rows.iter().map(|r| r.tags.as_slice()).collect::<Vec<_>>()),
        s(|r| r.statement_class.as_deref()),
        s(|r| r.statement_text.as_deref()),
        s(|r| Some(&r.outcome)),
        s(|r| r.error_class.as_deref()),
        s(|r| r.cancel_reason.as_deref()),
        t(|r| Some(r.submitted_ms)),
        t(|r| r.started_ms),
        t(|r| Some(r.ended_ms)),
        n(|r| r.queued_ns),
        n(|r| r.planning_ns),
        n(|r| r.wall_ns),
        n(|r| r.cpu_ns),
        n(|r| r.rows_read),
        n(|r| r.bytes_scanned),
        n(|r| r.rows_written),
        n(|r| r.bytes_written),
        Arc::new(BooleanArray::from_iter(
            rows.iter().map(|r| Some(r.result_cache_hit)),
        )),
        // The engine does not report what a statement read and wrote yet.
        no_objects(rows.len()),
        no_objects(rows.len()),
    ]
}
