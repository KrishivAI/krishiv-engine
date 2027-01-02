// SPDX-License-Identifier: Apache-2.0
//! Which output columns of a derived table are a window an inner `window(..)` added: the helpers the
//! time-window rewrite uses to forward `window_time(w)` and `window(w, ..)` over such a column.

use std::sync::Arc;

use krishiv_types::equals_ignore_case;

use super::{OUTER, WINDOW, call_of, output_names};
use crate::{ColumnNamesOp, Expr, ExprNode, LogicalPlan, PlanNode};

/// The input of a node whose output has its input's columns, with the same names, in the same places.
pub(super) fn kept_columns_input(node: &PlanNode) -> Option<&Arc<LogicalPlan>> {
    match node {
        PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Offset { input, .. }
        | PlanNode::Tail { input, .. }
        | PlanNode::Distinct { input }
        | PlanNode::ColumnNames {
            input,
            op: ColumnNamesOp::DeduplicateAll,
        }
        | PlanNode::Hint { input, .. }
        | PlanNode::JoinHint { input, .. }
        | PlanNode::Repartition { input, .. }
        | PlanNode::Sample { input, .. } => Some(input),
        _ => None,
    }
}

/// The column name of a one-part reference, or of a two-part one whose qualifier is the derived table's alias.
pub(super) fn derived_column_name<'a>(
    base: &Arc<LogicalPlan>,
    parts: &'a [String],
) -> Option<&'a str> {
    // A `WHERE` or an `ORDER BY` over the derived table leaves its alias in scope.
    let mut under = base;
    while let Some(input) = kept_columns_input(&under.node) {
        under = input;
    }
    match parts {
        [name] => Some(name),
        // A permanent view's alias is `spark_catalog.<namespace>.<view>` (`ALIAS_PART_SEP`
        // between the parts): the qualifier names the view, the last part.
        [qualifier, name]
            if matches!(&under.node, PlanNode::SubqueryAlias { alias, .. }
                if equals_ignore_case(alias, qualifier)
                    || alias
                        .rsplit(crate::plan::ALIAS_PART_SEP)
                        .next()
                        .is_some_and(|last| equals_ignore_case(last, qualifier))) =>
        {
            Some(name)
        }
        _ => None,
    }
}

/// Whether the output column `name` of `p` is the window column an inner `window(..)` added.
pub(super) fn is_window_column(p: &Arc<LogicalPlan>, name: &str) -> bool {
    if let Some(input) = kept_columns_input(&p.node) {
        return is_window_column(input, name);
    }
    match &p.node {
        PlanNode::SubqueryAlias { input, columns, .. } if columns.is_empty() => {
            is_window_column(input, name)
        }
        PlanNode::Project { input, exprs }
        | PlanNode::Aggregate {
            input,
            aggregates: exprs,
            ..
        } => match output_names(p)
            .iter()
            .position(|n| equals_ignore_case(n, name))
        {
            Some(at) => exprs.get(at).is_some_and(|e| is_window_item(input, e)),
            // No item is written with the name: it comes through a `*`.
            None => {
                exprs.iter().any(|e| matches!(e.node, ExprNode::Star(_)))
                    && is_window_column(input, name)
            }
        },
        // A renamed column list names its columns by position.
        _ => output_names(p)
            .iter()
            .position(|n| equals_ignore_case(n, name))
            .is_some_and(|at| is_window_output(p, at)),
    }
}

/// Whether the output column at `at` of `p` is that window column: `window`, under any alias, over the
/// time-window generator. By position, since two output columns may share a name.
pub(super) fn is_window_output(p: &Arc<LogicalPlan>, at: usize) -> bool {
    if let Some(input) = kept_columns_input(&p.node) {
        return is_window_output(input, at);
    }
    match &p.node {
        // A derived table may rename its columns; they keep their places.
        PlanNode::SubqueryAlias { input, .. } => is_window_output(input, at),
        PlanNode::Project { input, exprs }
        | PlanNode::Aggregate {
            input,
            aggregates: exprs,
            ..
        } => {
            // A `*` at or before `at` stands for an unknown number of columns.
            let Some(upto) = exprs.get(..=at) else {
                return false;
            };
            if upto.iter().any(|e| matches!(e.node, ExprNode::Star(_))) {
                return false;
            }
            is_window_item(input, &exprs[at])
        }
        _ => false,
    }
}

/// Whether the select item `e` over `input` is that window column.
pub(super) fn is_window_item(input: &Arc<LogicalPlan>, e: &Expr) -> bool {
    let read = match &e.node {
        ExprNode::Alias { expr, .. } => &expr.node,
        node => node,
    };
    let ExprNode::Column(c) = read else {
        return false;
    };
    let over_generator = matches!(
        &input.node,
        PlanNode::Generate { names, arg, .. }
            if matches!(names.as_slice(), [n] if n == WINDOW || n == OUTER)
                && call_of(arg, "__time_windows").is_some()
    );
    if over_generator {
        return c.name == [WINDOW] || c.name == [OUTER];
    }
    // A projection that forwards a column (`SELECT a.iw AS w FROM (..) a`). The whole reference
    // counts: `a.payload.iw` is a struct field, not the column `iw`.
    derived_column_name(input, &c.name).is_some_and(|inner| is_window_column(input, inner))
}
