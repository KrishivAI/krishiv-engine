// SPDX-License-Identifier: Apache-2.0
//! Python UDF calls planned as `PythonEval` nodes (design P2-T059 §2.2,
//! Spark's `ExtractPythonUDFs`).
//!
//! A node holding Python UDF calls (a projection, a filter, an aggregate's
//! keys and arguments, an inner join's condition) is planned over a
//! [`PhysNode::PythonEval`] that evaluates every call over **all** its input
//! rows and appends one column per call; the node then reads those columns.
//! So a call is never short-circuited inside `CASE`, `AND` or `OR`: a UDF
//! that raises on rows of a branch not taken still raises, as in Spark.
//!
//! The calls of one eval type whose arguments hold no other Python UDF call
//! share a node (equal calls of a deterministic UDF are evaluated once, those of a nondeterministic
//! one are not); a call over another
//! call's result, or calls of another eval type, go in a node above.
//!
//! A WebAssembly UDF call is planned the same way, in nodes of its own: one
//! node never mixes the two, so each node has one runtime.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use krishiv_common::error::{KrishivError, UnsupportedFeaturePythonUdfInOnClause};
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, JoinCondition,
    JoinKind, LogicalPlan, PythonEvalType, ResolvedExpr, ResolvedFunction,
};
use krishiv_types::DataType;

use super::ai_guard::{has_ai_call, holds_call};
use super::build::{Planned, Planner, has_subquery, internal};
use super::explain::ExplainNode;
use super::runtime_filter::kept;
use crate::error::Result;
use crate::physical::{PhysNode, PythonCallPlan, compile_all};
use crate::python_eval::output_schema;

/// What evaluates a UDF call outside the expression compiler: the calls of
/// one kind can share an eval node.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CallKind {
    /// A Python worker, by eval type.
    Python(PythonEvalType),
    /// The WebAssembly host.
    Wasm,
}

/// The kind of `e` if it is a Python or WebAssembly UDF call.
fn python_call(e: &Expr) -> Option<CallKind> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(f)) => match &f.id {
            FunctionId::PythonUdf { eval_type, .. } => Some(CallKind::Python(*eval_type)),
            FunctionId::WasmUdf { .. } => Some(CallKind::Wasm),
            _ => None,
        },
        _ => None,
    }
}

/// Whether the Python UDF calls `a` and `b` are one evaluation: the same node, or equal calls of a
/// deterministic UDF. Two equal calls of a nondeterministic UDF are two evaluations, as Spark's
/// `ExpressionSet` keeps them apart (`ExtractPythonUDFs`): `rnd(x)` written twice gives two values.
/// The identity check relies on `transform_up` keeping the `Arc` of unchanged nodes (`Expr::up` /
/// `map_children` do): a refactor that rebuilds them would make the extraction's `replaced` miss the call
/// and the extraction loop never end.
fn same_call(a: &Arc<Expr>, b: &Arc<Expr>) -> bool {
    if Arc::ptr_eq(a, b) {
        return true;
    }
    let deterministic = matches!(
        &a.node,
        ExprNode::Resolved(ResolvedExpr::Function(f)) if f.deterministic
    );
    deterministic && a == b
}

/// The address of `e`, the key a walk marks a visited node by.
///
/// Expressions are DAGs: the analyzer shares a subexpression by `Arc` (a
/// nested `decode` puts its inner expression in every search condition), so
/// a walk that does not skip a node it has seen visits the shared part once
/// per path to it, exponential in the nesting depth.
fn node_key(e: &Expr) -> usize {
    std::ptr::from_ref(e).addr()
}

/// Whether `e` holds a Python or WebAssembly UDF call anywhere (not inside subqueries,
/// which are planned on their own). Each shared node is visited once.
pub(crate) fn has_python_udf(e: &Expr) -> bool {
    has_python_udf_in(e, &|_| true, &mut HashSet::new())
}

/// Whether `e` holds a call of a Python aggregate UDF (the grouped or
/// window aggregate kinds): in a window, Spark's window aggregate, which
/// runs from P3-T014 PR-26c.
pub(crate) fn has_python_aggregate_udf(e: &Expr) -> bool {
    has_python_udf_in(
        e,
        &|k| {
            matches!(k, CallKind::Python(t) if matches!(
                t.kind(),
                krishiv_plan::PythonUdfKind::GroupedAgg | krishiv_plan::PythonUdfKind::WindowAgg
            ))
        },
        &mut HashSet::new(),
    )
}

fn has_python_udf_in(e: &Expr, of: &dyn Fn(CallKind) -> bool, seen: &mut HashSet<usize>) -> bool {
    if python_call(e).is_some_and(of) {
        return true;
    }
    if !seen.insert(node_key(e)) {
        return false;
    }
    let mut found = false;
    e.for_each_child(&mut |c| found = found || has_python_udf_in(c, of, seen));
    found
}

/// The Python UDF calls of `e` whose arguments hold none, in first-seen
/// order.
fn innermost(e: &Arc<Expr>, out: &mut Vec<Arc<Expr>>, seen: &mut HashSet<usize>) {
    if !seen.insert(node_key(e)) {
        return;
    }
    if python_call(e).is_some() {
        let mut nested = false;
        e.for_each_child(&mut |c| nested = nested || has_python_udf(c));
        if !nested {
            if !out.iter().any(|o| same_call(o, e)) {
                out.push(Arc::clone(e));
            }
            return;
        }
    }
    e.for_each_child(&mut |c| innermost(c, out, seen));
}

/// `exprs` with each call of `columns` replaced by a read of its column. A node the expressions share
/// stays shared, also between two of them: two copies of a model call would be two requests.
fn replaced(exprs: &[Arc<Expr>], columns: &[(Arc<Expr>, BoundColumn)]) -> Result<Vec<Arc<Expr>>> {
    fn within(
        e: Arc<Expr>,
        columns: &[(Arc<Expr>, BoundColumn)],
        done: &mut HashMap<*const Expr, Arc<Expr>>,
    ) -> Result<Arc<Expr>> {
        let key = Arc::as_ptr(&e);
        if let Some(out) = done.get(&key) {
            return Ok(Arc::clone(out));
        }
        let mut out = e.map_children(|c| within(c, columns, done))?;
        if python_call(&out).is_some()
            && let Some((_, column)) = columns.iter().find(|(call, _)| same_call(call, &out))
        {
            let read = ExprNode::Resolved(ResolvedExpr::Column(column.clone()));
            out = Arc::new(Expr::new(read));
        }
        done.insert(key, Arc::clone(&out));
        Ok(out)
    }
    // `exprs` keeps every node alive, so an address names one node throughout.
    let mut done = HashMap::new();
    exprs
        .iter()
        .map(|e| within(Arc::clone(e), columns, &mut done))
        .collect()
}

impl Planner<'_> {
    /// `input` under a `PythonEval` node for each round of the Python UDF
    /// calls in `exprs`, and `exprs` reading the calls' columns instead.
    /// Unchanged (no node) when `exprs` call no Python UDF.
    pub(crate) fn extract_python(
        &mut self,
        input: Planned,
        exprs: &[Arc<Expr>],
    ) -> Result<(Planned, Vec<Arc<Expr>>)> {
        self.extract_python_where(input, exprs, &|_| true)
    }

    /// [`Self::extract_python`] for the calls `wanted` accepts only (a
    /// join side's: the calls reading only its columns); the others stay in
    /// the expressions.
    pub(super) fn extract_python_where(
        &mut self,
        mut input: Planned,
        exprs: &[Arc<Expr>],
        wanted: &dyn Fn(&Expr) -> bool,
    ) -> Result<(Planned, Vec<Arc<Expr>>)> {
        let mut exprs = exprs.to_vec();
        if !exprs.iter().any(|e| has_python_udf(e)) {
            return Ok((input, exprs));
        }
        loop {
            let mut calls = Vec::new();
            let mut seen = HashSet::new();
            for e in &exprs {
                innermost(e, &mut calls, &mut seen);
            }
            calls.retain(|c| wanted(c));
            let Some(first) = calls.first().and_then(|c| python_call(c)) else {
                return Ok((input, exprs));
            };
            calls.retain(|c| python_call(c) == Some(first));
            let prefix = match first {
                CallKind::Python(_) => "pythonUDF",
                CallKind::Wasm => "wasmUDF",
            };
            let mut columns = Vec::with_capacity(calls.len());
            for (i, call) in calls.into_iter().enumerate() {
                let ExprNode::Resolved(ResolvedExpr::Function(f)) = &call.node else {
                    return Err(internal("a Python UDF call is not a function"));
                };
                let column = BoundColumn {
                    id: self.fresh_id(),
                    name: format!("{prefix}{i}"),
                    data_type: f.data_type.clone(),
                    nullable: true,
                };
                columns.push((call, column));
            }
            input = self.python_eval(input, &columns)?;
            exprs = replaced(&exprs, &columns)?;
        }
    }

    /// One `PythonEval` over `input` computing `columns`' calls.
    fn python_eval(
        &mut self,
        input: Planned,
        columns: &[(Arc<Expr>, BoundColumn)],
    ) -> Result<Planned> {
        let mut named = Vec::with_capacity(columns.len());
        let prepared = self.prepare(&[])?;
        for (call, column) in columns {
            if has_subquery(call) {
                return Err(super::build::unsupported(
                    "a subquery in the arguments of a Python or WebAssembly UDF",
                ));
            }
            let ExprNode::Resolved(ResolvedExpr::Function(f)) = &call.node else {
                return Err(internal("a Python UDF call is not a function"));
            };
            // A relation kind (design P3-T085) as a column expression: only
            // the scalar kinds, and the scalar iterator kinds (each a task
            // over the node's rows), run in a `PythonEval`.
            if let FunctionId::PythonUdf { eval_type, .. } = &f.id
                && !eval_type.is_scalar()
                && eval_type.kind() != krishiv_plan::PythonUdfKind::ScalarIter
            {
                return Err(super::build::unsupported(&format!(
                    "a Python UDF of eval type {} as a column expression",
                    eval_type.code()
                )));
            }
            // The arguments must compile over the input, as on the worker.
            let args: Vec<&Expr> = f.args.iter().map(AsRef::as_ref).collect();
            compile_all(&args, &input.layout, &input.schema, &self.values(&prepared))?;
            named.push((column.name.clone(), column.data_type.to_arrow()));
        }
        let schema = output_schema(&input.schema, &named);
        let mut layout = input.layout.clone();
        layout.extend(columns.iter().map(|(_, c)| c.id));
        let ordering = input.ordering.clone();
        let details = columns
            .iter()
            .map(|(call, c)| format!("{call} AS {}", c.name))
            .collect::<Vec<_>>()
            .join(", ");
        let node = PhysNode::PythonEval {
            input: Box::new(input.node),
            layout: input.layout,
            calls: columns
                .iter()
                .map(|(call, c)| PythonCallPlan {
                    call: Arc::clone(call),
                    output: c.id,
                })
                .collect(),
        };
        Ok(Planned {
            sites: kept(&input.sites, &layout),
            placement: input.placement.restrict(&layout),
            ordering,
            schema,
            node,
            layout,
            explain: ExplainNode::new("PythonEval", details, vec![input.explain]),
        })
    }

    /// A join whose condition calls Python UDFs (Spark's
    /// `ExtractPythonUDFFromJoinCondition`, `joins.scala` at v4.2.0): for an
    /// inner or cross join the conjuncts calling one become a filter above
    /// the join of the rest (a cross join when none is left). For the other
    /// join types a call reading both sides raises
    /// `UNSUPPORTED_FEATURE.PYTHON_UDF_IN_ON_CLAUSE`; a call reading one
    /// side is evaluated below that side, and the join reads its column
    /// (`research/spark-notes/python-udf-errors.md` §2: Spark accepts
    /// `f(a.id) = b.id` for every join type).
    pub(crate) fn join_with_python_udfs(
        &mut self,
        left: &Arc<LogicalPlan>,
        right: &Arc<LogicalPlan>,
        kind: JoinKind,
        on: &Arc<Expr>,
    ) -> Result<Planned> {
        if !matches!(kind, JoinKind::Inner | JoinKind::Cross) {
            return self.outer_join_with_python_udfs(left, right, kind, on);
        }
        let mut conjuncts = Vec::new();
        super::join::conjuncts_of(on, &mut conjuncts);
        let (udf, rest): (Vec<_>, Vec<_>) = conjuncts.into_iter().partition(|c| holds_call(c));
        let condition = match conjoined(rest) {
            Some(rest) => JoinCondition::On(rest),
            None => JoinCondition::None,
        };
        let joined = self.join(left, right, kind, &condition, None)?;
        let predicate =
            conjoined(udf).ok_or_else(|| internal("a Python UDF join without its conjuncts"))?;
        let (input, exprs) = self.extract_calls(joined, std::slice::from_ref(&predicate))?;
        let predicate = exprs
            .first()
            .ok_or_else(|| internal("a filter without a predicate"))?;
        self.filter(input, predicate)
    }
}

impl Planner<'_> {
    /// A filter whose predicate calls Python UDFs: the calls evaluated below
    /// it (`PythonEval`), the predicate reading their columns.
    pub(super) fn python_filter(
        &mut self,
        input: &Arc<LogicalPlan>,
        predicate: &Arc<Expr>,
    ) -> Result<Planned> {
        let input = self.plan(input)?;
        if has_ai_call(predicate) {
            return self.ai_filter(input, predicate);
        }
        let (input, exprs) = self.extract_python(input, std::slice::from_ref(predicate))?;
        let predicate = exprs
            .first()
            .ok_or_else(|| internal("a filter without a predicate"))?;
        self.filter(input, predicate)
    }

    /// The non-inner case of [`Self::join_with_python_udfs`].
    fn outer_join_with_python_udfs(
        &mut self,
        left: &Arc<LogicalPlan>,
        right: &Arc<LogicalPlan>,
        kind: JoinKind,
        on: &Arc<Expr>,
    ) -> Result<Planned> {
        let hints = (self.side_hint(left), self.side_hint(right));
        let (lp, rp) = (self.plan(left)?, self.plan(right)?);
        let lids: HashSet<AttrId> = lp.layout.iter().copied().collect();
        let rids: HashSet<AttrId> = rp.layout.iter().copied().collect();
        let reads_of = |e: &Expr| {
            let mut ids = HashSet::new();
            super::join::reads(e, &mut ids);
            ids
        };
        // A call reading both sides is Spark's error, whatever else it holds.
        let mut both = false;
        visit_calls(on, &mut |call| {
            let ids = reads_of(call);
            both = both
                || (ids.iter().any(|i| lids.contains(i)) && ids.iter().any(|i| rids.contains(i)));
        });
        if both {
            return Err(KrishivError::from(UnsupportedFeaturePythonUdfInOnClause {
                join_type: spark_join_type(kind).to_owned(),
            }));
        }
        if has_ai_call(on) {
            return self.outer_join_with_ai_calls((left, right), (lp, rp), hints, kind, on);
        }
        // A side's calls are those reading nothing of the other side: a call
        // over an inner one already extracted reads that call's new column,
        // in neither layout (review H1). A call with no column read is
        // evaluated with the left side.
        let on_left = |e: &Expr| !reads_of(e).iter().any(|i| rids.contains(i));
        let on_right = |e: &Expr| {
            let ids = reads_of(e);
            !ids.is_empty() && !ids.iter().any(|i| lids.contains(i))
        };
        let (lp, exprs) = self.extract_python_where(lp, std::slice::from_ref(on), &on_left)?;
        let (rp, exprs) = self.extract_python_where(rp, &exprs, &on_right)?;
        let on = exprs
            .first()
            .ok_or_else(|| internal("a join condition went missing"))?;
        if has_python_udf(on) {
            return Err(internal(
                "a Python UDF call in a join condition reads no side",
            ));
        }
        // A condition with Python UDF calls takes no build projection (S4').
        self.join_planned((left, right), (lp, rp), hints, kind, Some(on), None)
    }
}

/// Calls `f` with every Python UDF call in `e`, outer ones first.
fn visit_calls(e: &Expr, f: &mut dyn FnMut(&Expr)) {
    visit_calls_in(e, f, &mut HashSet::new());
}

fn visit_calls_in(e: &Expr, f: &mut dyn FnMut(&Expr), seen: &mut HashSet<usize>) {
    if !seen.insert(node_key(e)) {
        return;
    }
    if python_call(e).is_some() {
        f(e);
    }
    e.for_each_child(&mut |c| visit_calls_in(c, f, seen));
}

/// `conjuncts` joined by `AND`; `None` when there are none.
pub(super) fn conjoined(conjuncts: Vec<Arc<Expr>>) -> Option<Arc<Expr>> {
    conjuncts.into_iter().reduce(|l, r| {
        let nullable = nullable_of(&l) || nullable_of(&r);
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id: FunctionId::Builtin(Builtin::And),
                kind: FunctionKind::Scalar,
                args: vec![l, r],
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: DataType::Boolean,
                nullable,
                deterministic: true,
            },
        ))))
    })
}

/// Whether a boolean conjunct may be null (unknown: assume so).
fn nullable_of(e: &Expr) -> bool {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(f)) => f.nullable,
        ExprNode::Resolved(ResolvedExpr::Column(c)) => c.nullable,
        _ => true,
    }
}

/// Spark's `JoinType.sql` of `kind`, as `PYTHON_UDF_IN_ON_CLAUSE` names it.
fn spark_join_type(kind: JoinKind) -> &'static str {
    match kind {
        JoinKind::Inner => "INNER",
        JoinKind::Cross => "CROSS",
        JoinKind::LeftOuter | JoinKind::Single => "LEFT OUTER",
        JoinKind::RightOuter => "RIGHT OUTER",
        JoinKind::FullOuter => "FULL OUTER",
        JoinKind::LeftSemi => "LEFT SEMI",
        JoinKind::LeftAnti => "LEFT ANTI",
        _ => "EXISTENCE",
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use krishiv_plan::{
        AiCall, AiFunction, AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind,
        PythonEvalType, ResolvedExpr, ResolvedFunction,
    };
    use krishiv_types::DataType;

    use super::replaced;
    use crate::planner::ai_guard::{boolean_call, next_steps};

    fn udf_call() -> Arc<Expr> {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id: FunctionId::PythonUdf {
                    name: "f".to_owned(),
                    version: 1,
                    eval_type: PythonEvalType::ArrowBatched,
                    thread_safe: true,
                    arg_names: Vec::new(),
                },
                kind: FunctionKind::Scalar,
                args: Vec::new(),
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: DataType::Boolean,
                nullable: true,
                deterministic: true,
            },
        ))))
    }

    /// Two expressions over one node (a model call in a query) still share it once the Python UDF
    /// call below it is a column: a copy each would be computed twice.
    #[test]
    fn a_node_two_expressions_share_stays_one() {
        let call = udf_call();
        let shared = boolean_call(Builtin::Not, vec![Arc::clone(&call)], true);
        let over = boolean_call(Builtin::Not, vec![Arc::clone(&shared)], true);
        let column = BoundColumn {
            id: AttrId(7),
            name: "f".to_owned(),
            data_type: DataType::Boolean,
            nullable: true,
        };

        let out = replaced(&[shared, over], &[(call, column)]).unwrap();

        let ExprNode::Resolved(ResolvedExpr::Function(over)) = &out[1].node else {
            panic!("{:?} is not a call", out[1]);
        };
        assert!(Arc::ptr_eq(&out[0], &over.args[0]));
        let ExprNode::Resolved(ResolvedExpr::Function(shared)) = &out[0].node else {
            panic!("{:?} is not a call", out[0]);
        };
        assert!(matches!(
            &shared.args[0].node,
            ExprNode::Resolved(ResolvedExpr::Column(c)) if c.id == AttrId(7)
        ));
    }

    /// A model call two expressions share, over a Python UDF call, is one step once that call is a
    /// column: two would send each row to the provider twice.
    #[test]
    fn a_shared_model_call_over_a_python_call_is_one_step() {
        let call = udf_call();
        let ai =
            AiCall::new(AiFunction::Complete, "m").over(vec![Arc::clone(&call)], DataType::Boolean);
        let shared = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(ai))));
        let over = boolean_call(Builtin::Not, vec![Arc::clone(&shared)], true);
        let column = BoundColumn {
            id: AttrId(7),
            name: "pythonCall0".to_owned(),
            data_type: DataType::Boolean,
            nullable: true,
        };
        let out = replaced(&[shared, over], &[(call, column)]).unwrap();
        assert_eq!(next_steps(&out).unwrap().len(), 1);
    }
}
