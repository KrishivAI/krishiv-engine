// SPDX-License-Identifier: Apache-2.0
//! The column mapping of a write (LN-E2): how each column a statement writes follows from what it read.
//!
//! The analyzer's lineage pass describes a query's *output*; a write puts that output into a table's
//! columns by its own rules (by position, by name, a cast, a static partition, a `DEFAULT`). [`compose`]
//! joins the two, so it holds every rule and needs no session.

use std::collections::BTreeSet;
use std::sync::Arc;

use krishiv_common::config::{ConfigValue, LINEAGE_COLUMNS_ENABLED};
use krishiv_plan::analyzer::AnalyzedPlan;
use krishiv_plan::analyzer::lineage::{FilterKind, Leaf, Lineage, Source, Transform, lineage};

use crate::session::QueryEnv;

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
/// column order.
pub(crate) fn compose(query: &Lineage, assigned: &[(String, Assigned)]) -> WriteLineage {
    let columns = assigned.iter().filter_map(|(name, assigned)| {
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
    WriteLineage {
        columns: columns.collect(),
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
    if !env
        .config
        .get(&LINEAGE_COLUMNS_ENABLED)
        .and_then(ConfigValue::as_bool)
        .unwrap_or(false)
    {
        return None;
    }
    let query = match lineage(analyzed) {
        Ok(query) => query,
        Err(error) => {
            tracing::warn!(target: "krishiv::catalog", %error, "a write has no column lineage");
            return None;
        }
    };
    let written = compose(&query, &assigned());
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

impl crate::Session {
    /// Puts the lineage of a write that succeeded on its history row `id`.
    pub(super) fn record_lineage(&self, id: Option<String>, lineage: Option<Arc<WriteLineage>>) {
        if let (Some(id), Some(lineage)) = (id, lineage) {
            self.state.queries.set_column_lineage(&id, lineage);
        }
    }
}
