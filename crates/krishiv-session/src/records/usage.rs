// SPDX-License-Identifier: Apache-2.0
//! `system.usage`: what each statement used, one row per usage record kept.
//!
//! The figures of a record are cumulative from the start of its execution, so only the latest record of each worker
//! of an execution may be summed: `is_latest` marks it.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray};

use super::times;
use crate::events::{QueryRef, UsageKind, UsageRecord};
use crate::system::{Kind, Sources, labels_column, long, text};

const HOUR_MS: i64 = 3_600_000;

/// One usage record.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct UsageRow {
    /// Which execution the record is about, numbered by the store: a client can use a query id again.
    pub(super) execution: u64,
    pub(crate) compute_id: String,
    pub(crate) tags: Vec<(String, String)>,
    pub(crate) record: UsageRecord,
}

impl UsageRow {
    pub(super) fn new(execution: u64, query: &QueryRef, record: &UsageRecord) -> Self {
        Self {
            execution,
            compute_id: query.compute_id.clone(),
            tags: query.tags.clone(),
            record: record.clone(),
        }
    }

    /// Whether `later`, the next record of the same worker, takes this row's place: one progress record is kept per
    /// clock hour, and every final one.
    pub(super) fn replaced_by(&self, later: &Self) -> bool {
        let hour = |r: &Self| r.record.window_end_ms.div_euclid(HOUR_MS);
        self.record.kind == UsageKind::Progress
            && later.record.kind == UsageKind::Progress
            && self.execution == later.execution
            && hour(self) == hour(later)
    }

    /// The bytes the row holds outside itself.
    pub(super) fn heap_bytes(&self) -> usize {
        let r = &self.record;
        let opt = |s: &Option<String>| s.as_ref().map_or(0, String::len);
        self.compute_id.len()
            + r.record_id.session_id.len()
            + r.record_id.query_id.len()
            + opt(&r.record_id.worker_id)
            + r.principal.len()
            + opt(&r.delegated_by)
            + opt(&r.actor)
            + r.session_id.len()
            + r.compute_id.len()
            + opt(&r.workload_class)
            + opt(&r.resource_group)
            + opt(&r.statement_class)
            + crate::system::location_bytes_heap(&r.bytes_by_location)
            + self
                .tags
                .iter()
                .map(|(k, v)| size_of::<(String, String)>() + k.len() + v.len())
                .sum::<usize>()
    }
}

/// For each row, whether it is the latest of its worker in its execution: the highest `seq`, and of equal ones the row
/// that came last.
pub(super) fn latest(rows: &[Arc<UsageRow>]) -> Vec<bool> {
    let mut newest: HashMap<(u64, Option<&str>), usize> = HashMap::new();
    for (i, row) in rows.iter().enumerate() {
        let id = &row.record.record_id;
        let at = newest
            .entry((row.execution, id.worker_id.as_deref()))
            .or_insert(i);
        if rows[*at].record.record_id.seq <= id.seq {
            *at = i;
        }
    }
    let mut flags = vec![false; rows.len()];
    for i in newest.into_values() {
        flags[i] = true;
    }
    flags
}

/// The columns of `system.usage`: `(name, kind, nullable)`. New columns go at the end.
pub(crate) fn layout() -> Vec<(&'static str, Kind, bool)> {
    use Kind::{Flag, Labels, Long, Text, Time};
    vec![
        ("compute_id", Text, false),
        ("session_id", Text, false),
        ("query_id", Text, false),
        ("worker_id", Text, true),
        ("seq", Long, false),
        ("record_kind", Text, false),
        ("is_latest", Flag, false),
        ("principal", Text, false),
        ("delegated_by", Text, true),
        ("actor", Text, true),
        ("tags", Labels, false),
        ("statement_class", Text, true),
        ("workload_class", Text, true),
        ("resource_group", Text, true),
        ("window_start", Time, false),
        ("window_end", Time, false),
        ("wall_ns", Long, true),
        ("queued_ns", Long, true),
        ("planning_ns", Long, true),
        ("cpu_ns", Long, true),
        ("bytes_scanned", Long, true),
        ("rows_read", Long, true),
        ("files_read", Long, true),
        ("bytes_written", Long, true),
        ("rows_written", Long, true),
        ("files_written", Long, true),
        ("spill_bytes", Long, true),
        ("spill_files", Long, true),
        ("peak_memory_bytes", Long, true),
        ("result_cache_hit", Flag, false),
        ("fidelity", Text, false),
    ]
}

/// The rows of `system.usage` the query's principal sees, as the columns of [`layout`].
pub(crate) fn columns(sources: &Sources) -> Vec<ArrayRef> {
    let owner = (!sources.monitor.sees_all()).then(|| sources.monitor.owner());
    let rows = sources.records.usage(owner.as_deref());
    let s = |f: fn(&UsageRow) -> Option<&str>| text(rows.iter().map(|r| f(r)));
    let n = |f: fn(&UsageRecord) -> Option<i64>| long(rows.iter().map(|r| f(&r.record)));
    let progress = |r: &UsageRow| r.record.kind == UsageKind::Progress;
    vec![
        s(|r| Some(&r.compute_id)),
        s(|r| Some(&r.record.record_id.session_id)),
        s(|r| Some(&r.record.record_id.query_id)),
        s(|r| r.record.record_id.worker_id.as_deref()),
        n(|r| Some(i64::try_from(r.record_id.seq).unwrap_or(i64::MAX))),
        text(
            rows.iter()
                .map(|r| Some(if progress(r) { "progress" } else { "final" })),
        ),
        Arc::new(BooleanArray::from(latest(&rows))),
        s(|r| Some(&r.record.principal)),
        s(|r| r.record.delegated_by.as_deref()),
        s(|r| r.record.actor.as_deref()),
        labels_column(&rows.iter().map(|r| r.tags.as_slice()).collect::<Vec<_>>()),
        s(|r| r.record.statement_class.as_deref()),
        s(|r| r.record.workload_class.as_deref()),
        s(|r| r.record.resource_group.as_deref()),
        times(rows.iter().map(|r| Some(r.record.window_start_ms))),
        times(rows.iter().map(|r| Some(r.record.window_end_ms))),
        n(|r| r.wall_ns),
        n(|r| r.queued_ns),
        n(|r| r.planning_ns),
        n(|r| r.cpu_ns),
        n(|r| r.bytes_scanned),
        n(|r| r.rows_read),
        n(|r| r.files_read),
        n(|r| r.bytes_written),
        n(|r| r.rows_written),
        n(|r| r.files_written),
        n(|r| r.spill_bytes),
        n(|r| r.spill_files),
        n(|r| r.peak_memory_bytes),
        Arc::new(BooleanArray::from_iter(
            rows.iter().map(|r| Some(r.record.result_cache_hit)),
        )),
        text(
            rows.iter()
                .map(|r| Some(if progress(r) { "sampled" } else { "exact" })),
        ),
    ]
}
