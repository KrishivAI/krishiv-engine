// SPDX-License-Identifier: Apache-2.0
//! What a task may be run again over (design `P5-T021-fault-tolerance.md` §5.2 and §5.3):
//! [`order_insensitive`] for an expression, and [`Scan::repeatability`] for what a scan reads.

use std::ops::ControlFlow;

use krishiv_functions::registry::builtins;
use krishiv_types::DataType;

use crate::walk::{Node, visit_distinct};
use crate::{
    Expr, ExprNode, FunctionId, PythonEvalType, ReadSource, ResolvedExpr, ResolvedFunction, Scan,
};

/// Whether evaluating `e` over a set of rows gives the same values, bit for bit, for every order of
/// the rows and every cut of them into batches.
///
/// Every call in `e` must be deterministic and:
/// - an operator ([`Builtin`](crate::Builtin)), which reads one row;
/// - a registry function whose reviewed decision holds for its argument types
///   ([`OrderRule`](krishiv_functions::registry::OrderRule));
/// - a native UDF, or a Python UDF called row by row. The other Python kinds see a whole batch,
///   group or iterator, so how the rows were cut can show in their result. A WebAssembly UDF sees
///   a whole batch too.
///
/// `ansi` is the session's mode. A part pinned to ANSI mode ([`ResolvedExpr::EvalMode`]) makes the
/// whole expression count as ANSI, the stricter side (a sum that overflows raises).
///
/// What this function cannot judge is `false`: an unresolved call, a subquery that is not planned
/// yet, and a window expression, whose frame the physical operator judges.
#[must_use]
pub fn order_insensitive(e: &Expr, ansi: bool) -> bool {
    let ansi = ansi || pins_ansi(e);
    visit_distinct(Node::Expr(e), |n| {
        let holds = match n {
            Node::Expr(x) => node_holds(&x.node, ansi),
            // Only a subquery holds a plan, and it has stopped the walk.
            Node::Plan(_) => false,
        };
        if holds {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    })
    .is_continue()
}

fn pins_ansi(e: &Expr) -> bool {
    visit_distinct(Node::Expr(e), |n| match n {
        Node::Expr(Expr {
            node: ExprNode::Resolved(ResolvedExpr::EvalMode { ansi: true, .. }),
            ..
        }) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

fn node_holds(node: &ExprNode, ansi: bool) -> bool {
    match node {
        ExprNode::Function(_) | ExprNode::Subquery { .. } | ExprNode::Window(_) => false,
        ExprNode::Resolved(ResolvedExpr::Function(f)) => call_holds(f, None, ansi),
        ExprNode::Resolved(ResolvedExpr::FinalizeState {
            function, raw_type, ..
        }) => call_holds(function, Some(raw_type), ansi),
        // The rest have no rule of their own; the walk visits their children.
        _ => true,
    }
}

/// `raw_type` is the argument type of an aggregate whose call reads its state instead.
fn call_holds(f: &ResolvedFunction, raw_type: Option<&DataType>, ansi: bool) -> bool {
    if !f.deterministic {
        return false;
    }
    match &f.id {
        // An operator reads the values of one row.
        FunctionId::Builtin(_) | FunctionId::Udf { .. } => true,
        FunctionId::PythonUdf { eval_type, .. } => {
            matches!(eval_type, PythonEvalType::ArrowBatched)
        }
        // A module gets a whole batch of rows, and its instance keeps its memory from one batch to
        // the next. Marked deterministic or not, its result can depend on both the order and the cut.
        // A request to a model (`Ai`): running it again spends again and may answer otherwise.
        FunctionId::WasmUdf { .. } | FunctionId::Ai(_) => false,
        FunctionId::Registry { name, .. } => {
            let types = match raw_type {
                Some(t) => vec![t.clone()],
                // An unknown type is `Variant` here: no rule that reads the type holds for it.
                None => f
                    .args
                    .iter()
                    .map(|a| argument_type(a).unwrap_or(DataType::Variant))
                    .collect(),
            };
            builtins().order_insensitive(name, &types, ansi)
        }
    }
}

fn argument_type(e: &Expr) -> Option<DataType> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::StateInput { raw_type, .. }) => Some(raw_type.clone()),
        _ => crate::raises::type_of(e),
    }
}

/// Whether a second read of a source gives the same rows (design `P5-T021-fault-tolerance.md`
/// §5.3), so that a lost task may read its split again.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Repeatability {
    /// The plan pins what is read: a table version, or the rows themselves.
    Pinned,
    /// Files without a table version: the same rows as long as nobody replaces a file. A reader
    /// that reads one again must compare it with the size and the ETag or change time of the first
    /// read, and raise when they differ.
    IfUnchanged,
    /// Nothing promises the same rows. A source that says nothing about itself is this.
    NotRepeatable,
}

impl Scan {
    /// Whether a second read of this scan gives the same rows.
    #[must_use]
    pub fn repeatability(&self) -> Repeatability {
        match &self.source {
            ReadSource::Local(_) => Repeatability::Pinned,
            ReadSource::Table { .. } | ReadSource::Files { .. } if self.version.is_some() => {
                Repeatability::Pinned
            }
            // A table format is not one of these: without a pinned version, a second read can list
            // other files.
            ReadSource::Files { format, .. } if krishiv_io::is_spark_file_source(format) => {
                Repeatability::IfUnchanged
            }
            // A connector's version is its own promise, and it makes none here yet.
            ReadSource::Connector { .. } | ReadSource::Table { .. } | ReadSource::Files { .. } => {
                Repeatability::NotRepeatable
            }
        }
    }
}

#[cfg(test)]
#[path = "order_tests.rs"]
mod tests;
