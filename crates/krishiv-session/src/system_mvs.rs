// SPDX-License-Identifier: Apache-2.0
//! `system.materialized_views` and `system.mv_refreshes`: the materialized views a caller owns (all of
//! them with MANAGE) and their last refreshes, newest first. A failed refresh shows its error class, never
//! its message. A source that is the table of another view the caller sees has that view's name, as in `name`;
//! any other source is the store and the root of its table. A value the engine does not know yet is null.
//! Without the `delta` feature both are empty.

use std::sync::Arc;

use arrow_array::{ArrayRef, TimestampMicrosecondArray};

use crate::system::{Kind, Sources, long, text, text_list_column};

/// One row of `system.materialized_views`.
#[derive(Default)]
struct ViewRow {
    name: String,
    pipeline: Option<String>,
    state: String,
    refresh_mode: String,
    last_refresh_at: Option<i64>,
    last_refresh_kind: Option<String>,
    last_refresh_reason: Option<String>,
    last_refresh_reason_text: Option<String>,
    freshness_lag_ms: Option<i64>,
    sources: Vec<String>,
    row_count: Option<i64>,
    size_bytes: Option<i64>,
    error_class: Option<String>,
    error: Option<String>,
    primary_key: Option<String>,
    serving_index: Option<String>,
}

/// One row of `system.mv_refreshes`.
#[derive(Default)]
struct RefreshRow {
    mv_name: String,
    refresh_id: String,
    started_at: i64,
    finished_at: Option<i64>,
    kind: String,
    reason: String,
    reason_text: String,
    rows_inserted: Option<i64>,
    rows_deleted: Option<i64>,
    duration_ms: Option<i64>,
    error_class: Option<String>,
    error: Option<String>,
}

/// The columns of `system.materialized_views`, as `layout` names them.
pub(crate) fn layout() -> Vec<(&'static str, Kind, bool)> {
    vec![
        ("name", Kind::Text, false),
        ("pipeline", Kind::Text, true),
        ("state", Kind::Text, false),
        ("refresh_mode", Kind::Text, false),
        ("last_refresh_at", Kind::Time, true),
        ("last_refresh_kind", Kind::Text, true),
        ("last_refresh_reason", Kind::Text, true),
        ("last_refresh_reason_text", Kind::Text, true),
        ("freshness_lag_ms", Kind::Long, true),
        ("sources", Kind::TextList, false),
        ("row_count", Kind::Long, true),
        ("size_bytes", Kind::Long, true),
        ("error_class", Kind::Text, true),
        ("error", Kind::Text, true),
        ("primary_key", Kind::Text, true),
        ("serving_index", Kind::Text, true),
    ]
}

/// The columns of `system.mv_refreshes`.
pub(crate) fn refresh_layout() -> Vec<(&'static str, Kind, bool)> {
    vec![
        ("mv_name", Kind::Text, false),
        ("refresh_id", Kind::Text, false),
        ("started_at", Kind::Time, false),
        ("finished_at", Kind::Time, true),
        ("kind", Kind::Text, false),
        ("reason", Kind::Text, false),
        ("reason_text", Kind::Text, false),
        ("rows_inserted", Kind::Long, true),
        ("rows_deleted", Kind::Long, true),
        ("duration_ms", Kind::Long, true),
        ("error_class", Kind::Text, true),
        ("error", Kind::Text, true),
    ]
}

fn time(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(
        values
            .collect::<TimestampMicrosecondArray>()
            .with_timezone("UTC"),
    )
}

/// The arrays of `system.materialized_views`.
pub(crate) fn columns(sources: &Sources) -> Vec<ArrayRef> {
    let rows = data::views(sources);
    let lists: Vec<Vec<String>> = rows.iter().map(|r| r.sources.clone()).collect();
    vec![
        text(rows.iter().map(|r| Some(r.name.as_str()))),
        text(rows.iter().map(|r| r.pipeline.as_deref())),
        text(rows.iter().map(|r| Some(r.state.as_str()))),
        text(rows.iter().map(|r| Some(r.refresh_mode.as_str()))),
        time(rows.iter().map(|r| r.last_refresh_at)),
        text(rows.iter().map(|r| r.last_refresh_kind.as_deref())),
        text(rows.iter().map(|r| r.last_refresh_reason.as_deref())),
        text(rows.iter().map(|r| r.last_refresh_reason_text.as_deref())),
        long(rows.iter().map(|r| r.freshness_lag_ms)),
        text_list_column(&lists),
        long(rows.iter().map(|r| r.row_count)),
        long(rows.iter().map(|r| r.size_bytes)),
        text(rows.iter().map(|r| r.error_class.as_deref())),
        text(rows.iter().map(|r| r.error.as_deref())),
        text(rows.iter().map(|r| r.primary_key.as_deref())),
        text(rows.iter().map(|r| r.serving_index.as_deref())),
    ]
}

/// The arrays of `system.mv_refreshes`.
pub(crate) fn refresh_columns(sources: &Sources) -> Vec<ArrayRef> {
    let rows = data::refreshes(sources);
    vec![
        text(rows.iter().map(|r| Some(r.mv_name.as_str()))),
        text(rows.iter().map(|r| Some(r.refresh_id.as_str()))),
        time(rows.iter().map(|r| Some(r.started_at))),
        time(rows.iter().map(|r| r.finished_at)),
        text(rows.iter().map(|r| Some(r.kind.as_str()))),
        text(rows.iter().map(|r| Some(r.reason.as_str()))),
        text(rows.iter().map(|r| Some(r.reason_text.as_str()))),
        long(rows.iter().map(|r| r.rows_inserted)),
        long(rows.iter().map(|r| r.rows_deleted)),
        long(rows.iter().map(|r| r.duration_ms)),
        text(rows.iter().map(|r| r.error_class.as_deref())),
        text(rows.iter().map(|r| r.error.as_deref())),
    ]
}

#[cfg(not(feature = "delta"))]
mod data {
    use super::{RefreshRow, Sources, ViewRow};

    pub(super) fn views(_: &Sources) -> Vec<ViewRow> {
        Vec::new()
    }

    pub(super) fn refreshes(_: &Sources) -> Vec<RefreshRow> {
        Vec::new()
    }
}

#[cfg(feature = "delta")]
mod data {
    use std::collections::{BTreeSet, HashMap};

    use krishiv_plan::ivm::reason::{IncrementalMode, RefreshReason};

    use super::{RefreshRow, Sources, ViewRow};
    use crate::mv::choose::mode_of;
    use crate::mv::data_time::root_key;
    use crate::mv::store::{MvEntry, MvOwner, MvStorage, RefreshOutcome, RefreshRecord};

    /// The views the caller may see: its own, all with MANAGE, none inside a definer's statement.
    fn visible(sources: &Sources) -> Vec<(MvEntry, Vec<RefreshRecord>)> {
        let (Some(information), Some(store)) = (&sources.information, &sources.mvs) else {
            return Vec::new();
        };
        let principal = &information.principal;
        if principal.definer_for.is_some() {
            return Vec::new();
        }
        let manages = sources.monitor.manages();
        let own = MvOwner::new(
            principal.name.clone(),
            principal.tenant.clone(),
            principal.kind,
        );
        // A store that cannot be read shows no rows.
        let mut views = store.list().unwrap_or_default();
        views.retain(|v| manages || (principal.delegated_by.is_none() && v.entry.owner == own));
        views.sort_by(|a, b| a.entry.name.cmp(&b.entry.name));
        views
            .into_iter()
            .map(|v| {
                let history = store.history(&v.entry.name).unwrap_or_default();
                (v.entry, history)
            })
            .collect()
    }

    fn reason_text(id: &str) -> String {
        match RefreshReason::from_name(id) {
            RefreshReason::Unknown(_) => id.to_owned(),
            reason => reason.plain_text().into_owned(),
        }
    }

    /// The name of a refresh that recomputes the query, or that applies the sources' changes.
    fn kind(full: bool) -> &'static str {
        if full { "full" } else { "incremental" }
    }

    /// Whether the refresh recomputed the query, or failed after it was known that it must: it then has the
    /// reasons for it. One that had nothing to do recomputed nothing.
    fn was_full(record: &RefreshRecord) -> bool {
        record.outcome != RefreshOutcome::Skipped && !record.reasons.is_empty()
    }

    /// Whether the next refresh can only recompute the query: there is no saved state to go on from.
    fn next_is_full(entry: &MvEntry) -> bool {
        mode_of(&entry.definition) == IncrementalMode::Never || entry.state.root.is_none()
    }

    /// The rows of the view's table, when its current version is the one a full refresh wrote: any other
    /// commit counts the rows it changed, and so does a refresh whose rows are a sum.
    fn row_count(entry: &MvEntry, history: &[RefreshRecord]) -> Option<i64> {
        let newest = (history.iter().rev())
            .find(|r| matches!(r.outcome, RefreshOutcome::Committed { .. }))
            .filter(|r| was_full(r) && !r.rows_are_a_sum)?;
        match newest.outcome {
            RefreshOutcome::Committed {
                table_version,
                rows,
            } if entry.state.table_version == Some(table_version) => i64::try_from(rows).ok(),
            _ => None,
        }
    }

    fn failure(outcome: &RefreshOutcome) -> Option<String> {
        match outcome {
            RefreshOutcome::Failed { class, .. } => Some(class.clone()),
            _ => None,
        }
    }

    fn end_us(record: &RefreshRecord) -> Option<i64> {
        let duration = i64::try_from(record.duration_us).ok()?;
        record.started_us.checked_add(duration)
    }

    /// The quoted names of `views`, by the root and the id of the table each one's rows are in.
    struct Tables(HashMap<(String, String), String>);

    impl Tables {
        fn of<'a>(views: impl Iterator<Item = &'a MvEntry>) -> Self {
            let table = |entry: &MvEntry| {
                let MvStorage::Lake { location, .. } = &entry.storage;
                let at = (root_key(location), entry.table_id.clone()?);
                Some((at, crate::pipelines::quoted(&entry.name)))
            };
            Self(views.filter_map(table).collect())
        }

        /// How `system.materialized_views` names the source recorded as `<store> <root>`, read at
        /// `<table id>@<version>` ([`crate::delta::DeltaReads::root_version`]). The id tells a view's table
        /// from another that has been at its root.
        fn name(&self, source: &str, at: &str) -> String {
            let root = source.rsplit_once(' ').map_or(source, |(_, root)| root);
            let id = at.rsplit_once('@').map_or(at, |(id, _)| id);
            self.0
                .get(&(root_key(root), id.to_owned()))
                .map_or_else(|| source.to_owned(), Clone::clone)
        }
    }

    pub(super) fn views(sources: &Sources) -> Vec<ViewRow> {
        let visible = visible(sources);
        // Only the views the caller sees: a source never tells the name of another's view.
        let tables = Tables::of(visible.iter().map(|(entry, _)| entry));
        visible
            .into_iter()
            .map(|(entry, history)| {
                let last = history.last();
                let error_class = last.and_then(|r| failure(&r.outcome));
                let state = if error_class.is_some() {
                    "failed"
                } else if entry.state.refreshed_def.is_some() {
                    "fresh"
                } else {
                    "stale"
                };
                let reason = last.and_then(|r| r.reasons.first());
                let row_count = row_count(&entry, &history);
                let key = &entry.definition.primary_key;
                ViewRow {
                    name: crate::pipelines::quoted(&entry.name),
                    state: state.to_owned(),
                    refresh_mode: kind(next_is_full(&entry)).to_owned(),
                    last_refresh_at: last.and_then(end_us),
                    last_refresh_kind: last.map(|r| kind(was_full(r)).to_owned()),
                    last_refresh_reason: reason.cloned(),
                    last_refresh_reason_text: reason.map(|id| reason_text(id)),
                    // An entry written before `source_tables` has the versions only.
                    sources: entry
                        .state
                        .source_tables
                        .iter()
                        .chain(&entry.state.source_versions)
                        .map(|(source, at)| tables.name(source, at))
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect(),
                    row_count,
                    error_class,
                    primary_key: (!key.is_empty()).then(|| key.join(", ")),
                    ..ViewRow::default()
                }
            })
            .collect()
    }

    pub(super) fn refreshes(sources: &Sources) -> Vec<RefreshRow> {
        let mut rows = Vec::new();
        for (entry, history) in visible(sources) {
            let name = crate::pipelines::quoted(&entry.name);
            for record in history.iter().rev() {
                let reason = record.reasons.first().cloned().unwrap_or_default();
                rows.push(RefreshRow {
                    mv_name: name.clone(),
                    // The store holds one record per start time of a view.
                    refresh_id: format!("{}-{}", entry.id, record.started_us),
                    started_at: record.started_us,
                    finished_at: end_us(record),
                    kind: kind(was_full(record)).to_owned(),
                    reason_text: reason_text(&reason),
                    reason,
                    duration_ms: i64::try_from(record.duration_us / 1000).ok(),
                    error_class: failure(&record.outcome),
                    ..RefreshRow::default()
                });
            }
        }
        rows.sort_by_key(|a| std::cmp::Reverse(a.started_at));
        rows
    }
}
