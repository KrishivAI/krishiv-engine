// SPDX-License-Identifier: Apache-2.0
//! `system.materialized_view_checks`: the drift checks of the materialized views
//! (`krishiv.ivm.driftCheckInterval`), each view's oldest first. A principal sees the checks of its
//! own views; an operator sees every view's.

use std::sync::Arc;

use arrow_array::{ArrayRef, TimestampMicrosecondArray};

use super::store::{CheckOutcome, CheckRecord, MvEntry};
use crate::system::{Kind, Sources, long, text};

/// The columns of the table.
pub(crate) fn layout() -> Vec<(&'static str, Kind, bool)> {
    use Kind::{Long, Text, Time};
    vec![
        ("view", Text, false),
        ("owner", Text, false),
        ("started_at", Time, false),
        ("duration_ms", Long, false),
        // `clean`, `drifted`, `not_checked` or `failed`.
        ("outcome", Text, false),
        ("table_version", Long, true),
        ("rows", Long, true),
        ("missing_rows", Long, true),
        ("extra_rows", Long, true),
        // The table version of the repair.
        ("repaired_version", Long, true),
        // Why the view was not checked, or the error of a failed check.
        ("reason", Text, true),
    ]
}

/// One row.
struct Row {
    view: String,
    owner: String,
    check: CheckRecord,
}

impl Row {
    fn outcome(&self) -> &'static str {
        match self.check.outcome {
            CheckOutcome::Clean => "clean",
            CheckOutcome::Drifted { .. } => "drifted",
            CheckOutcome::NotChecked { .. } => "not_checked",
            CheckOutcome::Failed { .. } => "failed",
        }
    }

    /// The rows missing and extra, when the view was compared.
    fn differing(&self) -> Option<(u64, u64)> {
        match self.check.outcome {
            CheckOutcome::Clean => Some((0, 0)),
            CheckOutcome::Drifted { missing, extra, .. } => Some((missing, extra)),
            CheckOutcome::NotChecked { .. } | CheckOutcome::Failed { .. } => None,
        }
    }

    fn repaired(&self) -> Option<i64> {
        match self.check.outcome {
            CheckOutcome::Drifted { repaired, .. } => repaired,
            _ => None,
        }
    }

    fn reason(&self) -> Option<String> {
        match &self.check.outcome {
            CheckOutcome::NotChecked { reason } => Some(reason.clone()),
            CheckOutcome::Failed { class, message } => Some(format!("[{class}] {message}")),
            _ => None,
        }
    }
}

/// The rows of the views `shown` lets through.
fn rows(sources: &Sources, shown: impl Fn(&MvEntry) -> bool) -> Vec<Row> {
    let Some(store) = &sources.mvs else {
        return Vec::new();
    };
    let views = store.list().unwrap_or_else(|e| {
        tracing::warn!(target: "krishiv::mv", error = %e, "cannot list the materialized views");
        Vec::new()
    });
    let mut rows = Vec::new();
    for entry in views.into_iter().map(|v| v.entry).filter(|e| shown(e)) {
        match store.checks(&entry.name) {
            Ok(checks) => rows.extend(checks.into_iter().map(|check| Row {
                view: entry.name.join("."),
                owner: entry.owner.name.clone(),
                check,
            })),
            Err(e) => {
                tracing::warn!(target: "krishiv::mv", error = %e, "cannot read a view's drift checks");
            }
        }
    }
    rows
}

/// The columns of the table for the session that asked.
pub(crate) fn columns(sources: &Sources) -> Vec<ArrayRef> {
    let all = sources.monitor.sees_all();
    let rows = rows(sources, |e| all || sources.monitor.is(&e.owner));
    let count = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    let reasons: Vec<Option<String>> = rows.iter().map(Row::reason).collect();
    vec![
        text(rows.iter().map(|r| Some(r.view.as_str()))),
        text(rows.iter().map(|r| Some(r.owner.as_str()))),
        Arc::new(
            TimestampMicrosecondArray::from_iter(rows.iter().map(|r| Some(r.check.started_us)))
                .with_timezone("UTC"),
        ),
        long(rows.iter().map(|r| Some(count(r.check.duration_us / 1000)))),
        text(rows.iter().map(|r| Some(r.outcome()))),
        long(rows.iter().map(|r| r.check.table_version)),
        long(
            rows.iter()
                .map(|r| r.differing().map(|_| count(r.check.rows))),
        ),
        long(rows.iter().map(|r| r.differing().map(|d| count(d.0)))),
        long(rows.iter().map(|r| r.differing().map(|d| count(d.1)))),
        long(rows.iter().map(Row::repaired)),
        text(reasons.iter().map(Option::as_deref)),
    ]
}
