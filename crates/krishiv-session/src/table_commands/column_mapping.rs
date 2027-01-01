// SPDX-License-Identifier: Apache-2.0
//! The column mapping of a write (LN-E2): how each column a statement writes follows from what it read.
//!
//! The analyzer's lineage pass describes a query's *output*; a write puts that output into a table's
//! columns by its own rules (by position, by name, a cast, a static partition, a `DEFAULT`). [`compose`]
//! joins the two, so it holds every rule and needs no session.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use krishiv_common::config::{ConfigValue, LINEAGE_COLUMNS_ENABLED};
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::lineage::{FilterKind, Leaf, Lineage, Source, Transform, lineage};
use krishiv_plan::analyzer::{AnalyzedPlan, TableColumn};
use krishiv_plan::{BoundColumn, Expr};
use krishiv_types::DataType;

use super::merge::{MergeStatement, Resolved};
use super::row_level::Assignment;
use crate::Column;
use crate::dataframe::{Analysis, DataFrame, JoinType};
use crate::session::QueryEnv;
use crate::store::StoreColumn;

#[cfg(test)]
mod recorded;
#[cfg(test)]
mod tests;

/// How the written columns of one statement follow from what it read.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct WriteLineage {
    /// The columns the statement gave a value, in the table's column order.
    pub(crate) columns: Vec<TargetColumn>,
    /// The columns that decide which rows are written, sorted.
    pub(crate) filters: BTreeSet<(FilterKind, Leaf)>,
}

impl WriteLineage {
    /// The bytes it holds on the heap, roughly, for the query log's budget.
    pub(crate) fn heap_bytes(&self) -> usize {
        let leaf = |leaf: &Leaf| match leaf {
            Leaf::Table { name, column } | Leaf::View { name, column } => {
                name.iter()
                    .map(|n| size_of::<String>() + n.len())
                    .sum::<usize>()
                    + column.len()
            }
            Leaf::Path { url, column } => url.len() + column.len(),
            // A leaf kind added later: `write_lineage` refuses it, so none is stored.
            _ => 0,
        };
        let columns = self.columns.iter().map(|c| {
            let sources = c
                .sources
                .iter()
                .map(|s| size_of::<Source>() + leaf(&s.leaf));
            size_of::<TargetColumn>() + c.name.len() + sources.sum::<usize>()
        });
        let filters = self
            .filters
            .iter()
            .map(|(_, l)| size_of::<(FilterKind, Leaf)>() + leaf(l));
        size_of::<Self>() + columns.sum::<usize>() + filters.sum::<usize>()
    }
}

/// One written column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TargetColumn {
    /// The table's column.
    pub(crate) name: String,
    /// The leaves its value depends on, sorted.
    pub(crate) sources: BTreeSet<Source>,
    /// The strongest step on any path.
    pub(crate) transform: Transform,
}

/// What a write puts in one target column, as its own resolution decided it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Assigned {
    /// The query's output at `ordinal`, stored as it is or through a store-assignment `cast`.
    Output {
        /// The output's position.
        ordinal: usize,
        /// The value is cast to the column's type.
        cast: bool,
    },
    /// A static partition's value (`PARTITION (p = 1)`).
    Static,
    /// The column's own `DEFAULT`. A column without one is [`Self::Unset`]: the NULL the engine writes is
    /// not a value the statement gave.
    Default,
    /// The statement gives the column no value.
    Unset,
}

/// The lineage of a write: `query`'s lineage under the write's own assignment, `assigned` in the table's
/// column order. A column assigned more than once (by several clauses of a `MERGE`) depends on what any of
/// them reads, by the strongest step.
pub(crate) fn compose(query: &Lineage, assigned: &[(String, Assigned)]) -> WriteLineage {
    let written = assigned.iter().filter_map(|(name, assigned)| {
        let (sources, transform) = match assigned {
            Assigned::Output { ordinal, cast } => {
                let from = query.columns.get(*ordinal);
                debug_assert!(from.is_some(), "no output {ordinal} for column {name}");
                let from = from?;
                let transform = match from.transform {
                    Transform::Identity if *cast => Transform::Expression,
                    other => other,
                };
                (from.sources.clone(), transform)
            }
            Assigned::Static => (BTreeSet::new(), Transform::Literal),
            Assigned::Default => (BTreeSet::new(), Transform::Generated),
            Assigned::Unset => return None,
        };
        Some(TargetColumn {
            name: name.clone(),
            sources,
            transform,
        })
    });
    let mut columns: Vec<TargetColumn> = Vec::new();
    let mut at: HashMap<String, usize> = HashMap::new();
    for column in written {
        if let Some(seen) = at.get(&column.name).and_then(|i| columns.get_mut(*i)) {
            seen.sources.extend(column.sources);
            seen.transform = seen.transform.max(column.transform);
        } else {
            at.insert(column.name.clone(), columns.len());
            columns.push(column);
        }
    }
    WriteLineage {
        columns,
        filters: query.filters.clone(),
    }
}

/// The lineage of a write of `analyzed`'s output, or `None` when `krishiv.lineage.columns.enabled` is off
/// in `env` (then no pass runs). Lineage never fails a write: a pass that errors, or that names a table the
/// engine made for itself, is logged and gives `None`.
pub(crate) fn write_lineage(
    env: &QueryEnv,
    analyzed: &AnalyzedPlan,
    assigned: impl FnOnce() -> Vec<(String, Assigned)>,
) -> Option<Arc<WriteLineage>> {
    if !enabled(env) {
        return None;
    }
    shown(compose(&pass(analyzed)?, &assigned()))
}

/// Whether `krishiv.lineage.columns.enabled` is on in `env`.
fn enabled(env: &QueryEnv) -> bool {
    env.config
        .get(&LINEAGE_COLUMNS_ENABLED)
        .and_then(ConfigValue::as_bool)
        .unwrap_or(false)
}

/// The lineage pass over `analyzed`; an error is logged and gives `None`.
fn pass(analyzed: &AnalyzedPlan) -> Option<Lineage> {
    match lineage(analyzed) {
        Ok(query) => Some(query),
        Err(error) => {
            tracing::warn!(target: "krishiv::catalog", %error, "a write has no column lineage");
            None
        }
    }
}

/// `written`, unless it names a table the engine made for itself: that is logged and gives `None`.
fn shown(written: WriteLineage) -> Option<Arc<WriteLineage>> {
    let mut leaves = written
        .columns
        .iter()
        .flat_map(|c| c.sources.iter().map(|s| &s.leaf))
        .chain(written.filters.iter().map(|(_, leaf)| leaf));
    if leaves.any(is_hidden) {
        tracing::warn!(
            target: "krishiv::catalog",
            "a write has no column lineage: it names a table of the engine's own"
        );
        return None;
    }
    Some(Arc::new(written))
}

/// The top-level columns where an `UPDATE` of nested fields leaves some field as it is: the value it
/// writes depends on the column's own value too, which the check query does not read.
pub(super) fn retaining(columns: &[StoreColumn], assignments: &[Assignment]) -> Vec<String> {
    columns
        .iter()
        .filter(|c| {
            let paths: Vec<&[String]> = assignments
                .iter()
                .filter(|a| a.nested())
                .filter_map(|a| a.parts.split_first())
                .filter(|(first, _)| first.eq_ignore_ascii_case(&c.name))
                .map(|(_, rest)| rest)
                .collect();
            !paths.is_empty() && keeps_a_field(&c.data_type, &paths)
        })
        .map(|c| c.name.clone())
        .collect()
}

/// Whether some field of `data_type` is under none of the assigned `paths`.
fn keeps_a_field(data_type: &DataType, paths: &[&[String]]) -> bool {
    let DataType::Struct(fields) = data_type else {
        return false;
    };
    fields.fields().iter().any(|field| {
        let inner: Vec<&[String]> = paths
            .iter()
            .filter_map(|p| p.split_first())
            .filter(|(first, _)| first.eq_ignore_ascii_case(field.name()))
            .map(|(_, rest)| rest)
            .collect();
        inner.is_empty()
            || (inner.iter().all(|p| !p.is_empty()) && keeps_a_field(field.data_type(), &inner))
    })
}

/// Adds what `kept`, a query of the target's `column` alone, reads to that column's sources.
pub(super) fn retain(written: &mut Arc<WriteLineage>, column: &str, kept: &AnalyzedPlan) {
    let Some(read) = pass(kept).and_then(|l| l.columns.into_iter().next()) else {
        return;
    };
    let columns = &mut Arc::make_mut(written).columns;
    if let Some(target) = columns.iter_mut().find(|c| c.name == column) {
        target.sources.extend(read.sources);
    }
}

/// What an `UPDATE` puts in each column, in the order of `columns` (the statement's order when the store does
/// not know the table). `output` is the check query's: one column per assignment that is not a bare
/// `DEFAULT` (`assignments` pairs each one with whether it is).
pub(super) fn updated<'a>(
    columns: &[StoreColumn],
    assignments: impl Iterator<Item = (&'a Assignment, bool)>,
    output: &[BoundColumn],
) -> Vec<(String, Assigned)> {
    let mut next = 0;
    let mut out: Vec<(usize, String, Assigned)> = assignments
        .filter_map(|(a, bare_default)| {
            // A field assignment (`s.a`) rewrites the whole column `s`.
            let target = match a.parts.first() {
                Some(first) if a.nested() => first,
                _ => &a.column,
            };
            let at = columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(target));
            let column = at.and_then(|i| columns.get(i));
            let assigned = if !bare_default {
                let ordinal = next;
                next += 1;
                // The rebuilt struct is never its source unchanged.
                let cast = a.nested()
                    || match (output.get(ordinal), column) {
                        (Some(value), Some(column)) => value.data_type != column.data_type,
                        _ => false,
                    };
                Assigned::Output { ordinal, cast }
            } else if a.declared_default {
                Assigned::Default
            } else {
                Assigned::Unset
            };
            // A known table has no such column: the assignment of a row lineage column, which the
            // statement drops.
            if column.is_none() && !columns.is_empty() {
                return None;
            }
            let name = column.map_or_else(|| target.clone(), |c| c.name.clone());
            Some((at.unwrap_or(usize::MAX), name, assigned))
        })
        .collect();
    // Stable: columns the store does not know keep the statement's order.
    out.sort_by_key(|(at, ..)| *at);
    out.into_iter().map(|(_, name, a)| (name, a)).collect()
}

/// Whether `leaf` names something the engine registered for itself, which no user could look up.
fn is_hidden(leaf: &Leaf) -> bool {
    let hidden =
        |part: &str| part.starts_with("__krishiv_") || crate::catalog::is_reserved_view_name(part);
    match leaf {
        Leaf::Table { name, .. } | Leaf::View { name, .. } => name.iter().any(|part| hidden(part)),
        Leaf::Path { .. } => false,
        // A leaf kind added later is not shown until this function knows it.
        _ => true,
    }
}

/// What the probe of a `MERGE` selects, in order: per clause its values in column order, then its condition.
fn probe_items(clauses: &[Resolved]) -> impl Iterator<Item = &Expr> {
    clauses
        .iter()
        .flat_map(|c| c.exprs.iter().flatten().chain(&c.cond))
}

/// The lineage of a `MERGE` from `query`, its probe's lineage: a column depends on what any clause gives it,
/// and what a clause's condition reads decides which rows are written.
fn merged(
    mut query: Lineage,
    clauses: &[Resolved],
    columns: &[TableColumn],
    output: &[BoundColumn],
) -> WriteLineage {
    let mut assigned: Vec<(usize, String, Assigned)> = Vec::new();
    // Counts as `probe_items` does.
    let mut ordinal = 0;
    for clause in clauses {
        for (i, column) in columns.iter().enumerate() {
            if clause.exprs.get(i).is_none_or(Option::is_none) {
                continue;
            }
            let how = if clause.defaults.get(i) == Some(&true) {
                Assigned::Default
            } else {
                let cast = output
                    .get(ordinal)
                    .is_some_and(|value| value.data_type != column.data_type);
                Assigned::Output { ordinal, cast }
            };
            assigned.push((i, column.name.clone(), how));
            ordinal += 1;
        }
        if clause.cond.is_some() {
            if let Some(condition) = query.columns.get(ordinal) {
                let read = condition.sources.iter().map(|s| s.leaf.clone());
                query.filters.extend(read.map(|l| (FilterKind::Filter, l)));
            }
            ordinal += 1;
        }
    }
    assigned.sort_by_key(|(i, ..)| *i);
    let assigned: Vec<(String, Assigned)> =
        assigned.into_iter().map(|(_, name, a)| (name, a)).collect();
    compose(&query, &assigned)
}

impl crate::Session {
    /// The lineage of the `MERGE` `m` into a table of `columns`, whose clauses resolved to `clauses`. `None`
    /// when `krishiv.lineage.columns.enabled` is off in `env`; an error is logged and gives `None` too.
    ///
    /// The rewrite reads hidden tables (a pinned or spilled source, the target with row ids), so the pass
    /// runs over a query of its own that is never executed: the clauses' values and conditions over the
    /// target joined with `source`, the source as the statement wrote it.
    pub(super) async fn merge_lineage(
        &self,
        env: &QueryEnv,
        m: &MergeStatement,
        clauses: &[Resolved],
        columns: &[TableColumn],
        source: &DataFrame,
    ) -> Option<Arc<WriteLineage>> {
        if !enabled(env) {
            return None;
        }
        match self.merge_analysis(env, m, clauses, source).await {
            Ok(analysis) => shown(merged(
                pass(&analysis.analyzed)?,
                clauses,
                columns,
                &analysis.analyzed.output,
            )),
            Err(error) => {
                tracing::warn!(target: "krishiv::catalog", %error, "a write has no column lineage");
                None
            }
        }
    }

    /// `lineage`, where a column an `UPDATE SET *` rebuilds around struct fields its value lacks
    /// reads the target's column too. `columns` are the target's before any schema evolution.
    #[cfg(feature = "delta")]
    pub(super) async fn retain_in_merge(
        &self,
        mut lineage: Option<Arc<WriteLineage>>,
        m: &MergeStatement,
        clauses: &[Resolved],
        columns: &[TableColumn],
    ) -> Option<Arc<WriteLineage>> {
        let written = lineage.as_mut()?;
        for (i, column) in columns.iter().enumerate() {
            let keeps = clauses.iter().any(|c| {
                c.star_update
                    && c.types.get(i).and_then(Option::as_ref).is_some_and(|from| {
                        super::delta_evolution::has_more_fields(&column.data_type, from)
                    })
            });
            if !keeps {
                continue;
            }
            let name = column.name.replace('`', "``");
            let sql = format!("SELECT `{name}` FROM {}", m.target);
            let plain = self.with_locals(Vec::new());
            // Lineage never fails a write.
            if let Ok(kept) = plain.analyze_variable_query(&sql).await {
                retain(written, &column.name, &kept.analyzed);
            }
        }
        lineage
    }

    /// The analysis of `m`'s [`probe_items`] over its target joined with `source`.
    async fn merge_analysis(
        &self,
        env: &QueryEnv,
        m: &MergeStatement,
        clauses: &[Resolved],
        source: &DataFrame,
    ) -> Result<Arc<Analysis>, KrishivError> {
        // The target reads no local of a running script, as in the statement's own probe.
        let target = self
            .with_locals(Vec::new())
            .nested_frame(&format!("SELECT * FROM {}", m.target))
            .await?;
        let on = m.on.column(&env.parser)?;
        let mut items: Vec<Column> = probe_items(clauses)
            .enumerate()
            .map(|(i, e)| Column::new(e.clone()).alias(&format!("c{i}")))
            .collect();
        if items.is_empty() {
            items.push(crate::functions::lit(1));
        }
        target
            .alias(&m.target_alias)
            .join(&source.alias(&m.source_alias), on, JoinType::Inner)
            .select(items)
            .trial_analysis()
            .await
    }

    /// Puts the lineage of a write that succeeded on its history row `id`.
    pub(super) fn record_lineage(&self, id: Option<String>, lineage: Option<Arc<WriteLineage>>) {
        if let (Some(id), Some(lineage)) = (id, lineage) {
            self.state.queries.set_column_lineage(&id, lineage);
        }
    }
}
