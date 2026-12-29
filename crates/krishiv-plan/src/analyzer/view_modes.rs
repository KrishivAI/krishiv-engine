// SPDX-License-Identifier: Apache-2.0
//! The ANSI mode of a view's text: Spark runs the text of a view under the mode stored with it, whatever the reader's is.
//!
//! The text resolves in its mode (`Resolver::rel_on_stack`), and [`pin`] then marks what of it depends on the mode when it
//! runs: every scalar call and cast, each alone, is wrapped in [`ResolvedExpr::EvalMode`]. Each alone, so that a grouping
//! key and the same expression in the select list stay equal, and comparisons and `AND` stay bare, so that join keys
//! and filters are still found. An aggregate that depends on the mode carries it itself ([`ResolvedFunction::ansi`]).
//! The bounds of a `RANGE` frame are the exception: Spark computes them in the reader's mode. What has no mode of its
//! own yet (an AS OF join, an aggregate UDF) is refused in a text of the other mode, never run in the wrong one.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_types::DataType;

use super::AnalysisError;
use super::bind::{addr, unsupported};
use crate::{
    Builtin, Expr, ExprNode, FunctionId, FunctionKind, LogicalPlan, Origin, PlanNode, ResolvedExpr,
    ResolvedFunction,
};

/// The aggregates that Spark gives a mode when it makes them. The others give the same in both.
const MODE_AGGREGATES: [&str; 6] = ["avg", "corr", "mean", "regr_avgx", "regr_avgy", "sum"];

/// `plan`, the resolved text of a view, run in ANSI mode `ansi`; `other` when that is not the query's mode. The texts
/// of views in it with a mode of their own are pinned already, by address in `pinned`, and are not entered.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for what has no mode of its own, with `other` only.
pub(super) fn pin(
    plan: &Arc<LogicalPlan>,
    ansi: bool,
    other: bool,
    pinned: &HashMap<usize, Arc<LogicalPlan>>,
) -> Result<Arc<LogicalPlan>, AnalysisError> {
    Pins {
        ansi,
        other,
        pinned,
        plans: HashMap::new(),
        done: HashMap::new(),
    }
    .plan(plan)
}

struct Pins<'a> {
    ansi: bool,
    other: bool,
    /// The texts of views pinned to their own mode, by address.
    pinned: &'a HashMap<usize, Arc<LogicalPlan>>,
    /// The relations rewritten, by address; the original is kept so that its address stays its own.
    plans: HashMap<usize, (Arc<LogicalPlan>, Arc<LogicalPlan>)>,
    /// The expressions pinned, by address; the original is kept so that its address stays its own.
    done: HashMap<usize, (Arc<Expr>, Arc<Expr>)>,
}

impl Pins<'_> {
    fn plan(&mut self, plan: &Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, AnalysisError> {
        let key = addr(&**plan);
        if self.pinned.contains_key(&key) {
            return Ok(Arc::clone(plan));
        }
        if let Some((_, out)) = self.plans.get(&key) {
            return Ok(Arc::clone(out));
        }
        let p = Arc::clone(plan).map_children(|c| self.plan(&c))?;
        let out = self.node(p)?;
        self.plans.insert(key, (Arc::clone(plan), Arc::clone(&out)));
        Ok(out)
    }

    fn node(&mut self, p: Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, AnalysisError> {
        let origin = p.origin;
        match &p.node {
            PlanNode::AsOfJoin { .. } if self.other => Err(self.refused("an AS OF join", origin)),
            // These take a value, not an expression to run.
            PlanNode::Limit { .. }
            | PlanNode::Offset { .. }
            | PlanNode::Tail { .. }
            | PlanNode::Sample { .. }
            | PlanNode::Range { .. }
            | PlanNode::TableFunction { .. }
            | PlanNode::InlineTable { .. } => p.map_expressions(|e| {
                let pinned = self.expr(&e)?;
                if self.other && !Arc::ptr_eq(&pinned, &e) {
                    return Err(self.refused("a computed argument of a relation", e.origin));
                }
                Ok(e)
            }),
            _ => p.map_expressions(|e| self.expr(&e)),
        }
    }

    fn refused(&self, what: &str, origin: Origin) -> AnalysisError {
        unsupported(
            format!(
                "{what} in a view made with `spark.sql.ansi.enabled` = {}, when the session has the other value (set it \
                 to the view's to read the view)",
                self.ansi
            ),
            origin,
        )
    }

    fn expr(&mut self, e: &Arc<Expr>) -> Result<Arc<Expr>, AnalysisError> {
        if let Some((_, pinned)) = self.done.get(&addr(&**e)) {
            return Ok(Arc::clone(pinned));
        }
        let pinned = self.pinned(e)?;
        self.done
            .insert(addr(&**e), (Arc::clone(e), Arc::clone(&pinned)));
        Ok(pinned)
    }

    fn pinned(&mut self, e: &Arc<Expr>) -> Result<Arc<Expr>, AnalysisError> {
        // `None`: the node itself is the same in both modes.
        let nullable = match &e.node {
            // Pinned by a view or a function inside this text, in its own mode.
            ExprNode::Resolved(ResolvedExpr::EvalMode { .. }) => return Ok(Arc::clone(e)),
            ExprNode::Subquery { .. } => return self.subquery(e),
            ExprNode::Resolved(ResolvedExpr::Function(f)) => match f.kind {
                FunctionKind::Aggregate => return self.aggregate(e, f),
                FunctionKind::Scalar if !modeless(&f.id) => Some(f.nullable),
                _ => None,
            },
            ExprNode::Cast { .. } => Some(true),
            _ => None,
        };
        let inner = Arc::clone(e).map_children(|c| self.expr(&c))?;
        let Some(nullable) = nullable else {
            return Ok(inner);
        };
        let Some(data_type) = e.resolved_type() else {
            return if self.other {
                Err(self.refused("an expression of no known type", e.origin))
            } else {
                Ok(inner)
            };
        };
        Ok(self.in_mode(inner, data_type, nullable))
    }

    /// An aggregate call: one that depends on the mode takes it, unless a view inside this text gave it its own.
    fn aggregate(
        &mut self,
        e: &Arc<Expr>,
        f: &ResolvedFunction,
    ) -> Result<Arc<Expr>, AnalysisError> {
        if !matches!(f.id, FunctionId::Builtin(_) | FunctionId::Registry { .. }) {
            if self.other {
                return Err(self.refused(&format!("the aggregate `{}`", f.id.name()), e.origin));
            }
            return Arc::clone(e).map_children(|c| self.expr(&c));
        }
        let e = Arc::clone(e).map_children(|c| self.expr(&c))?;
        if f.ansi.is_some() || !MODE_AGGREGATES.contains(&f.id.name()) {
            return Ok(e);
        }
        let mut e = Arc::unwrap_or_clone(e);
        if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &mut e.node {
            f.ansi = Some(self.ansi);
        }
        Ok(Arc::new(e))
    }

    fn in_mode(&self, expr: Arc<Expr>, data_type: DataType, nullable: bool) -> Arc<Expr> {
        let origin = expr.origin;
        let node = ExprNode::Resolved(ResolvedExpr::EvalMode {
            ansi: self.ansi,
            expr,
            data_type,
            nullable,
        });
        Arc::new(Expr::new(node).with_origin(origin))
    }

    /// A subquery is of the text too: its relations are pinned as the others are.
    fn subquery(&mut self, e: &Arc<Expr>) -> Result<Arc<Expr>, AnalysisError> {
        let e = Arc::clone(e).map_children(|c| self.expr(&c))?;
        let mut e = Arc::unwrap_or_clone(e);
        if let ExprNode::Subquery { plan, .. } = &mut e.node {
            *plan = self.plan(plan)?;
        }
        Ok(Arc::new(e))
    }
}

/// Whether a call gives the same in both modes, its operands apart.
fn modeless(id: &FunctionId) -> bool {
    matches!(
        id,
        FunctionId::Builtin(
            Builtin::Eq
                | Builtin::EqNullSafe
                | Builtin::Lt
                | Builtin::LtEq
                | Builtin::Gt
                | Builtin::GtEq
                | Builtin::And
                | Builtin::Or
                | Builtin::Not
                | Builtin::IsNull
                | Builtin::IsNotNull
                | Builtin::In
                | Builtin::Between
                | Builtin::When
        )
    )
}
