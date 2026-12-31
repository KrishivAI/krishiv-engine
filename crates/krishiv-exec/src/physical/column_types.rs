// SPDX-License-Identifier: Apache-2.0
//! The Spark types of a node's output columns, read from the plan alone: a fragment is judged
//! ([`PhysNode::order_insensitive`]) where nothing is instantiated.

use arrow_schema::Schema;
use krishiv_common::stack::on_big_stack;
use krishiv_types::DataType;

use super::{PhysNode, ProjectItemPlan, ScanNode};
use crate::join::JoinType;
use crate::operators::FetchSlot;

/// What the plan says about a node's output columns.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct ColumnTypes {
    /// The leading columns, in order; `None` for one whose type the plan does not say.
    known: Vec<Option<DataType>>,
    /// These are all the columns. Otherwise others of unknown number follow.
    complete: bool,
}

impl ColumnTypes {
    /// Every column, in order.
    fn all(known: Vec<Option<DataType>>) -> Self {
        Self {
            known,
            complete: true,
        }
    }

    /// These columns, then others of unknown number.
    fn then_unknown(mut self) -> Self {
        self.complete = false;
        self
    }

    fn of_schema(schema: &Schema) -> Self {
        let fields = schema.fields().iter();
        Self::all(fields.map(|f| DataType::from_arrow_field(f).ok()).collect())
    }

    /// The type of column `i`, when the plan says it.
    pub(super) fn get(&self, i: usize) -> Option<&DataType> {
        self.known.get(i)?.as_ref()
    }

    /// The columns `indices` of these.
    fn select(&self, indices: impl Iterator<Item = usize>) -> Self {
        Self::all(indices.map(|i| self.get(i).cloned()).collect())
    }

    /// These columns, then `n` of unknown type.
    fn and_unknown(mut self, n: usize) -> Self {
        if self.complete {
            self.known.resize(self.known.len() + n, None);
        }
        self
    }

    /// These columns, then `next`'s. What follows an unknown number of columns has no known place.
    fn and(mut self, next: Self) -> Self {
        if self.complete {
            self.known.extend(next.known);
            self.complete = next.complete;
        }
        self
    }

    /// The types all of `branches` agree on (the branches of a `UNION ALL`, the projections of an
    /// expand).
    fn agreed(mut branches: impl Iterator<Item = Self>) -> Self {
        let Some(mut first) = branches.next() else {
            return Self::default();
        };
        for b in branches {
            for (i, t) in first.known.iter_mut().enumerate() {
                if t.as_ref() != b.get(i) {
                    *t = None;
                }
            }
            first.complete &= b.complete;
        }
        first
    }
}

impl PhysNode {
    /// The Spark types of the leading output columns, as far as the plan alone says them: `None`
    /// for a column of unknown type, and nothing for the columns after an unknown number of them.
    #[must_use]
    pub fn known_types(&self) -> Vec<Option<DataType>> {
        on_big_stack(|| self.column_types().known).unwrap_or_default()
    }

    /// The types of the output columns. It recurses: call it on a big stack.
    pub(super) fn column_types(&self) -> ColumnTypes {
        match self {
            Self::Scan(s) => scan_types(s),
            Self::OneRow => ColumnTypes::all(Vec::new()),
            Self::Range(_) => ColumnTypes::all(vec![Some(DataType::Long)]),
            Self::ExchangeSource { schema, .. } => ColumnTypes::of_schema(schema),

            Self::Filter { input, .. }
            | Self::Sort { input, .. }
            | Self::TopN { input, .. }
            | Self::Limit { input, .. }
            | Self::Tail { input, .. }
            | Self::Sample { input, .. }
            | Self::ReplicateRows { input, .. }
            | Self::WindowGroupLimit { input, .. }
            | Self::CollectMetrics { input, .. } => input.column_types(),
            Self::Exchange(e) => e.input.column_types(),
            Self::Union { inputs } => ColumnTypes::agreed(inputs.iter().map(Self::column_types)),

            Self::Project { input, items, .. } => item_types(items, &input.column_types()),
            Self::Expand {
                input, projections, ..
            } => {
                let input = input.column_types();
                ColumnTypes::agreed(projections.iter().map(|p| item_types(p, &input)))
            }
            // A partial phase writes several state columns for one aggregate.
            Self::Aggregate { input, aggregate } => input
                .column_types()
                .select(aggregate.group_by.iter().copied())
                .then_unknown(),
            Self::Window { input, window } => {
                input.column_types().and_unknown(window.functions.len())
            }
            Self::PythonEval { input, calls, .. } => input.column_types().and_unknown(calls.len()),
            Self::Generate { input, .. } => input.column_types().then_unknown(),
            Self::LateFetch {
                input,
                scan,
                output,
                ..
            } => {
                let (input, fetched) = (input.column_types(), scan_types(scan));
                let slots = output.iter().map(|slot| match *slot {
                    FetchSlot::Input(i) => input.get(i).cloned(),
                    FetchSlot::Fetched(i) => fetched.get(i).cloned(),
                });
                ColumnTypes::all(slots.collect())
            }

            Self::HashJoin(j) => {
                let received = j.probe.column_types();
                let probe = match j.select.as_ref().and_then(|s| s.columns.as_ref()) {
                    Some(columns) => received.select(columns.iter().map(|c| c.index)),
                    None => received,
                };
                join_types(j.join_type, probe, || j.build.column_types())
            }
            Self::SortMergeJoin(j) => join_types(j.join_type, j.probe.column_types(), || {
                j.build.column_types()
            }),
            Self::NestedLoopJoin(j) => join_types(j.join_type, j.probe.column_types(), || {
                j.build.column_types()
            }),
            Self::UnmatchedBuild(u) => {
                join_types(u.join_type, ColumnTypes::of_schema(&u.probe_schema), || {
                    ColumnTypes::of_schema(&u.build_schema)
                })
            }
            _ => ColumnTypes::default(),
        }
    }
}

fn scan_types(s: &ScanNode) -> ColumnTypes {
    // A pushed variant request replaces a column by what it extracts.
    if !s.scan.variant_requests.is_empty() {
        return ColumnTypes::default();
    }
    let columns = s.scan.output.iter().map(|c| Some(c.data_type.clone()));
    ColumnTypes::all(columns.collect()).and_unknown(if s.row_id { 2 } else { 0 })
}

fn item_types(items: &[ProjectItemPlan], input: &ColumnTypes) -> ColumnTypes {
    let types = items.iter().map(|i| match i {
        ProjectItemPlan::Column { index, .. } | ProjectItemPlan::NullOf { index, .. } => {
            input.get(*index).cloned()
        }
        ProjectItemPlan::Expr { expr, .. } => expr.resolved_type(),
    });
    ColumnTypes::all(types.collect())
}

/// The columns of a join ([`JoinType`]) of `probe` and `build`.
fn join_types(
    join_type: JoinType,
    probe: ColumnTypes,
    build: impl FnOnce() -> ColumnTypes,
) -> ColumnTypes {
    match join_type {
        JoinType::Inner | JoinType::LeftOuter | JoinType::RightOuter | JoinType::FullOuter => {
            probe.and(build())
        }
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::NullAwareAnti => probe,
        JoinType::Existence => probe.and(ColumnTypes::all(vec![Some(DataType::Boolean)])),
        JoinType::RightSemi | JoinType::RightAnti => build(),
    }
}

#[cfg(test)]
#[path = "column_types_tests.rs"]
mod tests;
